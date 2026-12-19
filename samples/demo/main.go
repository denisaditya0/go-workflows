// Package main is a self-contained tour of go-workflows and both observability
// surfaces:
//
//	GET /            feature checklist, live stats, and one-click scenarios
//	GET /diag/       server-rendered diagnostics UI (instances, history, trees)
//	GET /dashboard/  JSON control plane (instances, schedules, queues, registry)
//
// Run:
//
//	docker compose up -d            # or the local Postgres from pg.bat
//	go run ./samples/demo
//
// then open http://127.0.0.1:3000/.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/chain"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/middleware"
	"github.com/denisaditya0/go-workflows/samples"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/worker"
	"github.com/denisaditya0/go-workflows/workflow"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// A dedicated database keeps the demo isolated from other samples. Task
	// notifications (LISTEN/NOTIFY) and a stable worker name are enabled too.
	b := samples.NewBackend("demo", true,
		backend.WithTaskNotifications(),
		backend.WithWorkerName("demo-worker"),
	)

	db, ok := b.(diag.Backend)
	if !ok {
		panic("backend does not implement diag.Backend")
	}

	c := client.New(b)

	// Chains are registered in-process. Completing ChainPrepare starts ChainShip
	// without ChainPrepare knowing about it.
	rules := chain.NewRules(b.Options().Converter)
	if err := rules.Register(chain.ChainSpec{
		ID:     "demo-order",
		Source: ChainPrepare,
		Target: ChainShip,
		Args:   []any{"demo-order"},
	}); err != nil {
		panic(err)
	}
	hook := chain.NewHook(b, rules)
	defer hook.Close()

	opts := worker.WithScheduler(&scheduler.Options{
		PollInterval:  250 * time.Millisecond,
		LeaseDuration: 10 * time.Second,
		BatchSize:     50,
	})
	opts.WorkflowQueues = []workflow.Queue{workflow.QueueDefault, demoQueue, pausedQueue}
	opts.ActivityQueues = []workflow.Queue{workflow.QueueDefault, demoQueue, pausedQueue, rateLimitedQueue}
	// Keep task slots + pollers within the backend's default pool (20) so the demo
	// does not log a concurrency-budget warning at startup.
	opts.MaxParallelWorkflowTasks = 8
	opts.MaxParallelActivityTasks = 8
	opts.ActivityRateLimits = map[workflow.Queue]worker.QueueRateLimit{
		rateLimitedQueue: {PerSecond: 2, Burst: 2},
	}
	opts.Hooks = middleware.Hooks{hook}

	w := worker.New(b, opts)
	registerAll(w)

	if err := w.Start(ctx); err != nil {
		panic(err)
	}

	// Leave one queue paused so the demo can show pending tasks accumulating. The
	// landing page has Resume/Pause buttons for every queue.
	if err := w.PauseQueue(pausedQueue); err != nil {
		panic(err)
	}

	// Two durable schedules: a fixed interval and a cron macro.
	sched := w.Scheduler()
	if _, err := sched.Sync(ctx, []scheduler.ScheduleSpec{
		{ID: "demo-interval", Workflow: ScheduledTick, Interval: 20 * time.Second, Args: []any{"interval"}},
		{ID: "demo-cron", Workflow: ScheduledTick, Cron: "@every 30s", Args: []any{"cron"}},
	}, &scheduler.SyncOptions{DeleteMissing: true, Prefix: "demo-"}); err != nil {
		panic(err)
	}

	d := &demo{
		b:      b,
		db:     db,
		c:      c,
		w:      w,
		sched:  sched,
		logger: b.Options().Logger,
	}

	srv := samples.Serve("127.0.0.1:3000", d.mux())
	log.Println("demo:      http://127.0.0.1:3000/")
	log.Println("diag UI:   http://127.0.0.1:3000/diag/")
	log.Println("dashboard: http://127.0.0.1:3000/dashboard/api/stats")

	// Seed a mix of states so the dashboards are not empty on first load.
	d.seedAll(ctx)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig

	log.Println("shutting down...")
	cancel()
	_ = srv.Shutdown(context.Background())

	if err := w.WaitForCompletion(); err != nil {
		log.Println("worker shutdown:", err)
	}
}

// registerAll registers every workflow and activity used by the demo.
func registerAll(w *worker.Worker) {
	workflows := []workflow.Workflow{
		HelloWorkflow,
		TreeWorkflow,
		TreeChild,
		ParallelWorkflow,
		TimerWorkflow,
		SignalWorkflow,
		LongRunningWorkflow,
		ContinueWorkflow,
		FailWorkflow,
		PanicWorkflow,
		RetryWorkflow,
		ComplexWorkflow,
		InfoWorkflow,
		QueueWorkflow,
		RateLimitedWorkflow,
		ChainPrepare,
		ChainShip,
		ScheduledTick,
	}
	for _, wf := range workflows {
		if err := w.RegisterWorkflow(wf); err != nil {
			panic(err)
		}
	}

	activities := []workflow.Activity{
		Add,
		SleepyAdd,
		AlwaysFail,
		FailFirstNTimes,
		RecordShipment,
	}
	for _, a := range activities {
		if err := w.RegisterActivity(a); err != nil {
			panic(err)
		}
	}
}
