package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/postgres"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/internal/pgenv"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var b = flag.String("backend", "postgres", "Backend to use. Supported backends are:\n- postgres\n")
var timeout = flag.Duration("timeout", time.Second*30, "Timeout for the benchmark run")
var scenario = flag.String("scenario", "basic", "Scenario to run. Supported scenarios are:\n- basic\n- timer\n")
var runs = flag.Int("runs", 1, "Number of root workflows to start")
var depth = flag.Int("depth", 2, "Depth of mid workflows")
var fanOut = flag.Int("fanout", 2, "Number of child workflows to execute per root/mid workflow")
var leafFanOut = flag.Int("leaffanout", 2, "Number of leaf workflows to execute per mid workflow")
var activities = flag.Int("activities", 2, "Number of activities to execute per leaf workflow")
var resultSize = flag.Int("resultsize", 100, "Size of activity result payload in bytes")
var format = flag.String("format", "text", "Output format. Supported formats are:\n- text\n- csv\n")
var cacheSize = flag.Int("cachesize", 128, "Size of the workflow executor cache")
var batch = flag.Int("batch", 1, "Tasks claimed per poll; values > 1 exercise the batch claim path")
var workers = flag.Int("workers", 1, "Number of workers polling the same queues (exercises SKIP LOCKED contention)")

func main() {
	flag.Parse()

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(*timeout).Add(time.Second*5))
	defer cancel()

	mm := newMemMetrics()
	ba := getBackend(*b,
		backend.WithLogger(slog.New(&nullHandler{})),
		backend.WithMetrics(mm),
		// The benchmark's -resultsize flag may exceed the production default
		// payload limit; measurement should not be capped by it.
		backend.WithMaxPayloadSize(0),
	)
	defer ba.Close()

	wo := worker.DefaultOptions
	wo.WorkflowExecutorCacheSize = *cacheSize
	wo.WorkflowBatchSize = *batch
	wo.ActivityBatchSize = *batch

	// Start N workers against the same queues so concurrent claimants exercise
	// the FOR UPDATE SKIP LOCKED path (the claim indexes' reason to exist).
	for i := 0; i < *workers; i++ {
		w := worker.New(ba, &wo)

		w.RegisterWorkflow(Root)
		w.RegisterWorkflow(Mid)
		w.RegisterWorkflow(Leaf)
		w.RegisterWorkflow(TimerRoot)
		w.RegisterActivity(Activity)

		if err := w.Start(ctx); err != nil {
			panic(err)
		}
	}

	c := client.New(ba)

	start := time.Now()
	wg := sync.WaitGroup{}
	for i := 0; i < *runs; i++ {
		var instance *workflow.Instance
		var err error

		switch *scenario {
		case "basic":
			instance, err = c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
				InstanceID: fmt.Sprintf("root-%d", i),
			}, Root, &MidInput{
				FanOut: *fanOut,
				Depth:  *depth,

				LeafFanOut: *leafFanOut,

				Activities:       *activities,
				PayloadSizeBytes: *resultSize,
			})
		case "timer":
			instance, err = c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
				InstanceID: fmt.Sprintf("timer-%d", i),
			}, TimerRoot)
		default:
			log.Fatalf("unsupported scenario %q (want basic or timer)", *scenario)
		}
		if err != nil {
			panic(err)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			err := c.WaitForWorkflowInstance(ctx, instance, *timeout)
			if err != nil {
				panic(fmt.Errorf("Workflow instance %s failed: %w", instance.InstanceID, err))
			}
		}()
	}

	wg.Wait()

	end := time.Now()

	switch *format {
	case "text":
		log.Println("Ran", *runs, "root workflows in", end.Sub(start).Seconds(), "seconds")
		mm.Print()

	case "csv":
		fmt.Printf(
			"%s,%v,%s,%d,%d,%d,%d,%d,%d\n",
			*b, end.Sub(start).Seconds(), *scenario, *runs, *depth, *fanOut, *leafFanOut, *activities, *resultSize)
	}
}

func getBackend(b string, opt ...backend.BackendOption) backend.Backend {
	switch b {
	case "postgres":
		cfg := pgenv.MustLoad()
		db, err := sql.Open("pgx", cfg.DSN("postgres"))
		if err != nil {
			panic(err)
		}
		if _, err := db.Exec("DROP DATABASE IF EXISTS bench WITH (FORCE)"); err != nil {
			panic(fmt.Errorf("dropping database: %w", err))
		}

		if _, err := db.Exec("CREATE DATABASE bench"); err != nil {
			panic(fmt.Errorf("creating database: %w", err))
		}

		if err := db.Close(); err != nil {
			panic(err)
		}

		return postgres.NewPostgresBackend(cfg.Host, cfg.Port, cfg.User, cfg.Password, "bench", postgres.WithBackendOptions(opt...),
			postgres.WithPostgresOptions(func(db *sql.DB) {
				db.SetMaxOpenConns(100)
			}))

	default:
		panic("unknown backend " + b)
	}
}
