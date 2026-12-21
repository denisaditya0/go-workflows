package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Queues used by the demo. The default queue is used for most scenarios; the
// others make queue selection, rate limiting, and pausing observable.
var (
	demoQueue        = workflow.Queue("demo-queue")
	rateLimitedQueue = workflow.Queue("demo-rate-limited")
	pausedQueue      = workflow.Queue("demo-paused")
)

// ---- Activities ----

// Add is the simple activity used by most workflows.
func Add(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}

// SleepyAdd blocks for a while so concurrent/rate-limited runs are visible.
func SleepyAdd(ctx context.Context, a, b int, d time.Duration) (int, error) {
	select {
	case <-time.After(d):
		return a + b, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// AlwaysFail fails deterministically. It is used to demonstrate a failed
// workflow.
func AlwaysFail(ctx context.Context, msg string) (int, error) {
	return 0, errors.New(msg)
}

// failCounters tracks, per key, how many times FailFirstNTimes has run. The state
// lives in the activity (not the workflow), so it is not replayed and cannot
// affect workflow determinism.
var failCounters sync.Map // string -> *atomic.Int64

// FailFirstNTimes fails its first `failures` invocations for a key, then
// succeeds. Used to show activity retries.
func FailFirstNTimes(ctx context.Context, key string, failures int) (int, error) {
	v, _ := failCounters.LoadOrStore(key, new(atomic.Int64))
	n := v.(*atomic.Int64).Add(1)
	if int(n) <= failures {
		return 0, fmt.Errorf("transient failure %d/%d", n, failures)
	}
	return int(n), nil
}

// RecordShipment is used by the timer and chain scenarios.
func RecordShipment(ctx context.Context, orderID string) (string, error) {
	return "recorded:" + orderID, nil
}

// ---- Workflows ----

// HelloWorkflow is the simplest end-to-end example: one activity.
func HelloWorkflow(ctx workflow.Context, name string, n int) (int, error) {
	workflow.Logger(ctx).Info("hello", "name", name, "n", n)
	return workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, n, 1).Get(ctx)
}

// TreeWorkflow starts several child workflows so the diagnostics tree view has
// something to render.
func TreeWorkflow(ctx workflow.Context, children int) (int, error) {
	total := 0
	for i := 0; i < children; i++ {
		r, err := workflow.CreateSubWorkflowInstance[int](ctx, workflow.DefaultSubWorkflowOptions, TreeChild, i+1).Get(ctx)
		if err != nil {
			return 0, fmt.Errorf("tree child %d: %w", i, err)
		}
		total += r
	}
	return total, nil
}

// TreeChild is a sub-workflow that runs one activity.
func TreeChild(ctx workflow.Context, n int) (int, error) {
	return workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, n, 10).Get(ctx)
}

// ParallelWorkflow runs activities concurrently with workflow.Go + WaitGroup.
func ParallelWorkflow(ctx workflow.Context, n int) (int, error) {
	wg := workflow.NewWaitGroup()

	results := make([]int, n)
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		i := i
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			results[i], errs[i] = workflow.ExecuteActivity[int](
				ctx, workflow.DefaultActivityOptions, SleepyAdd, i, 1, 500*time.Millisecond,
			).Get(ctx)
		})
	}

	wg.Wait(ctx)

	total := 0
	for i := range errs {
		if errs[i] != nil {
			return 0, errs[i]
		}
		total += results[i]
	}
	return total, nil
}

// TimerWorkflow waits on a durable timer, then runs an activity.
func TimerWorkflow(ctx workflow.Context, d time.Duration) (string, error) {
	workflow.Logger(ctx).Info("waiting on timer", "duration", d)
	if _, err := workflow.ScheduleTimer(ctx, d).Get(ctx); err != nil {
		return "", err
	}
	return workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, RecordShipment, "timer").Get(ctx)
}

// SignalWorkflow blocks until it receives an "approve" signal. The landing page
// lists instances of this workflow so you can signal them without curl.
func SignalWorkflow(ctx workflow.Context) (string, error) {
	v, ok := workflow.NewSignalChannel[string](ctx, "approve").Receive(ctx)
	if !ok {
		return "", nil
	}
	return "approved: " + v, nil
}

// LongRunningWorkflow stays active for a long time so it can be canceled or
// terminated from the diagnostics UI.
func LongRunningWorkflow(ctx workflow.Context, d time.Duration) (string, error) {
	if _, err := workflow.ScheduleTimer(ctx, d).Get(ctx); err != nil {
		return "", err
	}
	return "finished after " + d.String(), nil
}

// ContinueWorkflow demonstrates ContinueAsNew: each execution advances `step`
// and starts a fresh execution until `total` is reached.
func ContinueWorkflow(ctx workflow.Context, step, total int) (string, error) {
	if _, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, step, 1).Get(ctx); err != nil {
		return "", err
	}

	if step+1 < total {
		return "", workflow.ContinueAsNew(ctx, step+1, total)
	}

	return fmt.Sprintf("continued through %d executions", total), nil
}

// FailWorkflow finishes with an error so the diagnostics UI shows a failed
// instance.
func FailWorkflow(ctx workflow.Context) (string, error) {
	_, err := workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
		RetryOptions: workflow.RetryOptions{MaxAttempts: 1},
	}, AlwaysFail, "intentional demo failure").Get(ctx)
	if err != nil {
		return "", fmt.Errorf("activity failed: %w", err)
	}
	return "unreachable", nil
}

// PanicWorkflow panics inside workflow code. The executor records this as a
// failed instance rather than crashing the worker.
func PanicWorkflow(ctx workflow.Context) (string, error) {
	panic("intentional workflow panic")
}

// RetryWorkflow retries a flaky activity with exponential backoff.
func RetryWorkflow(ctx workflow.Context, key string) (int, error) {
	opts := workflow.ActivityOptions{
		RetryOptions: workflow.RetryOptions{
			MaxAttempts:        5,
			FirstRetryInterval: 500 * time.Millisecond,
			BackoffCoefficient: 2,
			MaxRetryInterval:   3 * time.Second,
		},
	}
	return workflow.ExecuteActivity[int](ctx, opts, FailFirstNTimes, key, 2).Get(ctx)
}

// ComplexInput and ComplexOutput exercise struct (nested) serialization.
type ComplexInput struct {
	Name   string
	Age    int
	Tags   []string
	Nested struct {
		Enabled bool
		Weight  float64
	}
}

type ComplexOutput struct {
	Greeting string
	Score    float64
	Tags     []string
}

// ComplexWorkflow takes and returns nested structs.
func ComplexWorkflow(ctx workflow.Context, in ComplexInput) (ComplexOutput, error) {
	r, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, in.Age, 1).Get(ctx)
	if err != nil {
		return ComplexOutput{}, err
	}

	return ComplexOutput{
		Greeting: "hello " + in.Name,
		Score:    float64(r) * in.Nested.Weight,
		Tags:     in.Tags,
	}, nil
}

// InfoWorkflow reads its own history length before and after an activity.
func InfoWorkflow(ctx workflow.Context) (string, error) {
	logger := workflow.Logger(ctx)

	before := workflow.InstanceExecutionDetails(ctx).HistoryLength
	logger.Info("history length", "phase", "before", "length", before)

	if _, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, 1, 1).Get(ctx); err != nil {
		return "", err
	}

	after := workflow.InstanceExecutionDetails(ctx).HistoryLength
	logger.Info("history length", "phase", "after", "length", after)

	return fmt.Sprintf("history grew from %d to %d", before, after), nil
}

// QueueWorkflow is created on a custom queue (by the caller); its activity
// inherits that queue.
func QueueWorkflow(ctx workflow.Context, label string) (string, error) {
	r, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, 1, 2).Get(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %d", label, r), nil
}

// RateLimitedWorkflow schedules several activities on the rate-limited queue.
func RateLimitedWorkflow(ctx workflow.Context, n int) (int, error) {
	wg := workflow.NewWaitGroup()

	results := make([]int, n)
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		i := i
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			results[i], errs[i] = workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
				Queue: rateLimitedQueue,
			}, Add, i, 1).Get(ctx)
		})
	}

	wg.Wait(ctx)

	total := 0
	for i := range errs {
		if errs[i] != nil {
			return 0, errs[i]
		}
		total += results[i]
	}
	return total, nil
}

// ChainPrepare is a source workflow. It does not know about ChainShip: the demo
// registers a chain rule that starts ChainShip when this completes.
func ChainPrepare(ctx workflow.Context, orderID string) (string, error) {
	workflow.Logger(ctx).Info("preparing order", "order", orderID)
	if _, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Add, 1, 1).Get(ctx); err != nil {
		return "", err
	}
	return "prepared:" + orderID, nil
}

// ChainShip is the chain target, started automatically after ChainPrepare.
func ChainShip(ctx workflow.Context, orderID string) (string, error) {
	workflow.Logger(ctx).Info("shipping order", "order", orderID)
	if _, err := workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, RecordShipment, orderID).Get(ctx); err != nil {
		return "", err
	}
	return "shipped:" + orderID, nil
}

// ScheduledTick is a trivial workflow used by the demo schedules.
func ScheduledTick(ctx workflow.Context, source string) error {
	workflow.Logger(ctx).Info("scheduled tick", "source", source, "at", workflow.Now(ctx))
	return nil
}
