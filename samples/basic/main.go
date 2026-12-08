// Package main is a minimal end-to-end example: workflow, activity, worker,
// client, durable schedule (Sync), and the optional dashboard.
//
//	docker compose up -d && go run ./samples/basic
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/denisaditya0/go-workflows/activity"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/dashboard"
	"github.com/denisaditya0/go-workflows/samples"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/worker"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/google/uuid"
)

// BasicWorkflow runs one activity and returns its result.
func BasicWorkflow(ctx workflow.Context, name string, n int) (int, error) {
	workflow.Logger(ctx).Info("workflow started", "name", name, "n", n)
	return workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, n, 1).Get(ctx)
}

// Add is an ordinary activity (registered by name with the worker).
func Add(ctx context.Context, a, b int) (int, error) {
	activity.Logger(ctx).Info("activity running", "a", a, "b", b)
	return a + b, nil
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1) Backend (Postgres), dedicated database for this sample.
	b := samples.GetBackend("basic", true)

	// 2) Worker: registers code and runs the durable scheduler loop.
	w := worker.New(b, worker.WithScheduler(&scheduler.Options{
		PollInterval: 250 * time.Millisecond,
	}))
	if err := w.RegisterWorkflow(BasicWorkflow); err != nil {
		panic(err)
	}
	if err := w.RegisterActivity(Add); err != nil {
		panic(err)
	}
	if err := w.Start(ctx); err != nil {
		panic(err)
	}

	c := client.New(b)

	// 3) One-off run through the client and wait for the result.
	instance, err := c.CreateWorkflowInstance(ctx,
		client.WorkflowInstanceOptions{InstanceID: uuid.NewString()},
		BasicWorkflow, "one-shot", 41)
	if err != nil {
		panic(err)
	}
	result, err := client.GetWorkflowResult[int](ctx, c, instance, 10*time.Second)
	if err != nil {
		panic(err)
	}
	log.Println("one-off result:", result)

	// 4) Durable schedule, reconciled declaratively (idempotent).
	sched := w.Scheduler()
	res, err := sched.Sync(ctx, []scheduler.ScheduleSpec{
		{
			ID:       "basic-tick",
			Workflow: BasicWorkflow,
			Interval: 500 * time.Millisecond,
			Args:     []any{"scheduled", 1},
		},
	}, &scheduler.SyncOptions{DeleteMissing: true, Prefix: "basic-"})
	if err != nil {
		panic(err)
	}
	log.Printf("schedules: created=%v updated=%v unchanged=%v deleted=%v",
		res.Created, res.Updated, res.Unchanged, res.Deleted)

	// 5) Optional JSON control plane over generic concepts (instances,
	//    schedules, registry names).
	reader, ok := b.(dashboard.Reader)
	if !ok {
		panic("backend does not implement dashboard.Reader")
	}
	mux := http.NewServeMux()
	mux.Handle("/dashboard/", http.StripPrefix("/dashboard", dashboard.NewServeMux(dashboard.Options{
		Reader:    reader,
		Client:    c,
		Scheduler: sched,
		Registry:  w.Registry(),
	})))
	go func() {
		log.Println("dashboard: http://localhost:3001/dashboard/api/stats")
		if err := http.ListenAndServe(":3001", mux); err != nil {
			log.Println("dashboard server:", err)
		}
	}()

	// Let the schedule fire a couple of times, then drain and exit.
	time.Sleep(2 * time.Second)
	cancel()
	if err := w.WaitForCompletion(); err != nil {
		log.Println("worker shutdown:", err)
	}
}
