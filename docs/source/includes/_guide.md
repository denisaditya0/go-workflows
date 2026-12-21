# Guide

## Writing workflows

```go
func Workflow1(ctx workflow.Context) error {
}
```

Workflows must accept `workflow.Context` as their first parameter. They can also receive any number of inputs parameters afterwards. Parameters need to be serializable (e.g., no `chan`s etc.) by the default or any custom _Converter_.

Workflows must return an `error` and optionally one additional result, which again needs to be serializable by the used _Converter_.

## Registering workflows

```go
var b engine.Backend
w := worker.New(b)

w.RegisterWorkflow(Workflow1)
```

Workflows needs to be registered with the worker before they can be started. The name is automatically inferred from the function name.

## Writing activities

```go
func Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}

func Activity2(ctx context.Context) error {
	return a + b, nil
}
```

Activities must accept a `context.Context` as their first parameter. They can also receive any number of inputs parameters afterwards. Parameters need to be serializable (e.g., no `chan`s etc.) by the default or any custom _Converter_. Activities must return an `error` and optionally one additional result, which again needs to be serializable by the used _Converter_.

## Registering activities

> Register activities as functions:

```go
func Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}

var w worker.Worker
w.RegisterActivity(Activity1)
```

> Register activities using a `struct`. `SharedState` will be available to all activities executed by this worker:

```go
type act struct {
	SharedState int
}

func (a *act) Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b + act.SharedState, nil
}

func (a *act) Activity2(ctx context.Context, a int) (int, error) {
	return a * act.SharedState, nil
}

var w worker.Worker

a := &act{
  SharedState: 12,
}

w.RegisterActivity(a)
```

Similar to workflows, activities need to be registered with the worker before they can be started.

Activites can be registered as plain `func`s or as methods on a `struct`. The latter is useful if you want to provide some shared state to activities, for example, a database connection.

To execute activities registered as methods on a `struct`, pass the method to `workflow.ExecuteActivity`.

> Calling activities registered on a struct

```go
// ...
var a *act

r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, a.Activity1, 35, 12).Get(ctx)
if err != nil {
	// handle error
}

// Output r1 = 47 + 12 (from the worker registration) = 59
```

## Starting workflows

```go
wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
	InstanceID: uuid.NewString(),
}, Workflow1, "input-for-workflow")
if err != nil {
	// ...
}
```

`CreateWorkflowInstance` on a client instance will start a new workflow instance. Pass options, a workflow to run, and any inputs.

## Listing workflow instances

`ListWorkflowInstances` pages through instances newest-first and supports filters. It
requires a backend that implements `engine.Visibility` (PostgreSQL does).

```go
active := engine.WorkflowInstanceStateActive
instances, err := c.ListWorkflowInstances(ctx, engine.InstanceFilter{
	State:    &active,                             // active / continued / finished
	Queue:    "default",
	Metadata: map[string]string{"source": "batch"}, // JSONB containment
}, "", "", 50)
```

Filters: `State`, `Queue`, `WorkflowName` (substring), `FailedOnly`, `QuarantinedOnly`,
and `Metadata` (all key/value pairs must match). Pagination is keyset-based
(`created_at DESC, instance_id DESC`); pass the last row's `InstanceID`/`ExecutionID` as
the `after` cursor to get the next page. Metadata containment is backed by a GIN index.

## Canceling workflows

```go
var c *client.Client
err = c.CancelWorkflowInstance(context.Background(), workflowInstance)
if err != nil {
	panic("could not cancel workflow")
}
```

Create a `Client` instance then then call `CancelWorkflow` to cancel a workflow. When a workflow is canceled, its workflow context is canceled. Any subsequent calls to schedule activities or sub-workflows will immediately return an error, skipping their execution. Any activities already running when a workflow is canceled will still run to completion and their result will be available.

Sub-workflows will be canceled if their parent workflow is canceled.

### Perform any cleanup in cancelled workflow

```go
func Workflow2(ctx workflow.Context, msg string) (string, error) {
	defer func() {
		if errors.Is(ctx.Err(), workflow.Canceled) {
			// Workflow was canceled. Get new context to perform any cleanup activities
			ctx := workflow.NewDisconnectedContext(ctx)

			// Execute the cleanup activity
			if err := workflow.ExecuteActivity[any](ctx, workflow.DefaultActivityOptions, ActivityCleanup).Get(ctx); err != nil {
				logger.Error("could not perform cleanup", "err", err)
			}
		}
	}()

	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ActivityCancel, 1, 2).Get(ctx)
	if err != nil {  // <---- Workflow is canceled while this activity is running
		return errors.Wrap(err, "could not get ActivityCancel result")
	}

	// r1 will contain the result of ActivityCancel
	// ⬇ ActivitySkip will be skipped immediately
	r2, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ActivitySkip, 1, 2).Get(ctx)
	if err != nil {
		return errors.Wrap(err, "could not get ActivitySkip result")
	}

	return "some result", nil
}
```

If you need to run any activities or make calls using `workflow.Context` you need to create a new context with `workflow.NewDisconnectedContext`, since the original context is canceled at this point.

## Terminating workflows

Cancellation is cooperative: a workflow that never yields (or ignores cancellation) keeps
running. To force-stop an instance without running any of its code, terminate it:

```go
err := c.TerminateWorkflowInstance(ctx, workflowInstance, "stuck after deploy")
if err != nil {
	// engine.ErrInstanceNotFound, or ErrNotSupported on a backend that cannot terminate
}
```

Terminate transitions the instance to `Finished` immediately, appends a
`WorkflowExecutionTerminated` history event (so `GetWorkflowResult` returns
`client.ErrWorkflowTerminated`), discards its queued work, and records the promoted error.
It is idempotent — terminating an already-terminal instance is a no-op. It requires a
backend that implements `engine.WorkflowTerminator` (the PostgreSQL backend does).

Use **cancel** when the workflow should clean up; use **terminate** when it must stop now.

## Batch operations

For signaling, canceling, terminating, or removing many instances, the client exposes
batch helpers that fan out the single-instance calls with bounded concurrency (default
8, configurable with `WithBatchConcurrency`):

```go
results, err := c.BatchTerminateWorkflowInstances(ctx, instances, "stuck after deploy",
	client.WithBatchConcurrency(4))
if err != nil {
	// err is a *client.BatchError when at least one item failed.
	// results still has one entry per input, in input order.
}

results, err = c.BatchSignalWorkflow(ctx, []string{"batch-1", "batch-2"}, "go", "value")
// results[i].InstanceID / ExecutionID / Err
```

Available helpers: `BatchSignalWorkflow`, `BatchCancelWorkflowInstances`,
`BatchTerminateWorkflowInstances`, and `BatchRemoveWorkflowInstances` (for an explicit
list; `RemoveWorkflowInstances` remains the time-based retention sweep).

Each item is an independent operation, not one transaction: some items may succeed while
others fail. Results are always aligned with the input slice and returned even when some
items fail. A non-nil error is a `*client.BatchError`; use `errors.Is`/`errors.As` to
inspect the underlying item failures, or read each `BatchResult.Err`. Existing client
middleware wraps every item. Batch signal validates the signal name and converts the
argument once before running; a nil instance is reported as an item error. Items not yet
started when the context is canceled fail with `ctx.Err()`.

## Workers

```go
defaultWorker := worker.New(mb, &worker.Options{})

workflowWorker := worker.NewWorkflowWorker(b, &worker.WorkflowWorkerOptions{})

activityWorker := worker.NewActivityWorker(b, &worker.ActivityWorkerOptions{})
```

There are three different types of workers:

- the default worker is a combined worker that listens to both workflow and activity queues
- a workflow worker that only listens to workflow queues
- an activity worker that only listens to activity queues

```go
defaultWorker.RegisterWorkflow(Workflow1)
defaultWorker.RegisterActivity(Activity1)

ctx, cancel := context.WithCancel(context.Background())
defaultWorker.Start(ctx)

cancel()
defaultWorker.WaitForCompletion()
```

All workers have the same simple interface. You can register workflows and activities, start the worker, and when shutting down wait for all pending tasks to be finished.

### Polling and shutdown tuning

Each worker polls its queue(s). `WorkflowPollingInterval` / `ActivityPollingInterval`
(default 200ms) set the base cadence, and `MaxWorkflowPollingInterval` /
`MaxActivityPollingInterval` bound adaptive backoff on empty polls: the interval
grows on consecutive empty polls (doubling, capped at the maximum) and resets to
the base cadence as soon as a poll finds work. The maximum defaults to
`worker.DefaultMaxPollingInterval` (2s) when the backend cannot push task-ready
notifications, and to the engine's 30s default when
`engine.WithTaskNotifications` is enabled — so idle workers stop hammering the
database with claim queries instead of polling at the base rate forever. Set a
negative value to disable backoff (fixed base cadence), or a positive value to
pick your own cap.

`WorkflowBatchSize` / `ActivityBatchSize` control how many tasks one poll may claim
(default 1; set `N > 1` to batch). Batching claims several tasks in a single
`FOR UPDATE SKIP LOCKED` transaction, cutting round-trips under load. Claimed tasks
still respect `MaxParallelWorkflowTasks` / `MaxParallelActivityTasks`, which cap
concurrent execution (default 100 each when left at 0; a negative value means
no limit).

`WaitForCompletion` waits for in-flight tasks to finish. Set `Options.DrainTimeout`
to bound that wait: tasks still running when it elapses are canceled so shutdown
cannot hang on a stuck task. The zero value waits indefinitely.

```go
w := worker.New(b, &worker.Options{
	MaxWorkflowPollingInterval: 2 * time.Second,
	MaxActivityPollingInterval: 2 * time.Second,
	DrainTimeout:               30 * time.Second,
})
```

To shut down cleanly, cancel the context passed to `worker.Start` and then call
`worker.WaitForCompletion`. Pollers stop, in-flight tasks drain (bounded by
`DrainTimeout`), and hooks implementing `io.Closer` (e.g. chain hooks) are closed; the
retention cleaner and the LISTEN/NOTIFY listener stop with the worker/backend.

**Set `DrainTimeout` in production.** With the default `0`, `WaitForCompletion` waits
indefinitely, so a genuinely stuck task can hang shutdown; a bounded value cancels
in-flight tasks so the process can exit.

### Task-ready notifications (PostgreSQL)

Workers poll on a fixed cadence by default. On PostgreSQL you can opt into
`LISTEN/NOTIFY` so a worker polls immediately when new work is enqueued:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithTaskNotifications(),
))
```

With notifications enabled the worker also turns on adaptive backoff automatically
(`MaxPollingInterval` defaults to 30s, multiplier 2.0), so it polls frequently only after
a wakeup and backs off while idle. Polling remains the fallback if a notification is
missed; tune the cap with `MaxWorkflowPollingInterval` / `MaxActivityPollingInterval`.

The listener uses one connection from the pool and reports
`workflows.notify.listener.connected` (gauge) and `workflows.notify.listener.reconnects`
(counter) so missed-wakeup windows are visible. It is opt-in; disabling it restores plain
periodic polling.

## Queues

Workers can pull workflow and activity tasks from different queues. By default workers listen to two queues:

- `default`
- `_system_` for system workflows and activities

For now, every worker will _always_ pull from `_system_`, but you can configure other queues you want to listen to. All worker options `struct`s take a `Queues` option.

When starting workflows, creating sub-workflow instances, or scheduling activities you can pass a queue you want the task to be scheduled on.

The default behavior if no explicit queue is given:

- **Starting a workflow**: the default queue is `default`.
- **Creating a sub-workflow instance**: the default behavior is to inherit the queue from the parent workflow instance.
- **Scheduling an activity**: the default behavior is to inherit the queue from the parent workflow instance.

### Rate limiting activities

Queues are also the unit of rate limiting. Give the activities that call a
fragile dependency their own queue and cap how fast that queue starts tasks:

```go
w := worker.New(b, &worker.Options{
	ActivityWorkerOptions: worker.ActivityWorkerOptions{
		ActivityQueues: []workflow.Queue{"default", "billing-api"},
		ActivityRateLimits: map[workflow.Queue]worker.QueueRateLimit{
			"billing-api": {PerSecond: 5, Burst: 10},
		},
	},
})
```

```go
// These start at most 5/s (after a 10-task burst).
workflow.ExecuteActivity[T](ctx, workflow.ActivityOptions{Queue: "billing-api"}, Charge, order)
```

Details that matter:

- **The gate is applied at claim time.** A throttled queue is simply not polled,
  so excess tasks wait in the database. They do not occupy a worker slot and do
  not burn an activity lease while waiting.
- **Other queues are unaffected.** `default` keeps running at full speed, which is
  the whole point: one slow dependency cannot starve unrelated work.
- **The limit is per worker process.** With N workers the effective ceiling is
  N × `PerSecond`. Size accordingly, or run one dedicated worker for a strict
  global cap.
- `Burst` allows a back-to-back start after an idle period; values below 1 are
  treated as 1. A `PerSecond` of 0 or less disables the limit for that queue.
- With batching enabled, a batch claim is capped to the tokens available, so
  batching does not overshoot the configured rate.

### Runtime admission controls

Workers can be throttled while running without resizing the database pool. Keep
the pool fixed and adapt work to it:

```go
// Pause a queue: pollers stop claiming it; in-flight tasks finish normally.
w.PauseQueue("billing-api")
w.ResumeQueue("billing-api")

// Change or clear a queue's activity rate limit at runtime.
w.SetActivityRateLimit("billing-api", worker.QueueRateLimit{PerSecond: 2, Burst: 4})
w.ClearActivityRateLimit("billing-api")
```

- `PauseQueue` stops both workflow and activity polling for the queue (the gate
  is shared by the engine workers). Tasks already in flight complete normally;
  new tasks wait in the backend until `ResumeQueue`.
- `SetActivityRateLimit` takes effect on the next poll and resets that queue's
  burst bucket to full. `ClearActivityRateLimit` (or `PerSecond <= 0`) removes
  the limit. A workflow-only worker has no activity worker, so
  `SetActivityRateLimit` returns an error.
- `ActivityRateLimit(queue)` returns the current limit, if any.

Budget worker concurrency against the fixed pool rather than growing connections:

```
MaxParallelWorkflowTasks + MaxParallelActivityTasks + pollers + headroom <= MaxOpenConns
```

The Postgres LISTEN connection (when notifications are enabled) and any health
or dashboard connections also count against `MaxOpenConns`. If workers exceed
the pool, work does not fail fast: tasks wait for an available connection until
the query or task timeout, and throughput is capped by the pool, not by the
worker concurrency. These controls are per process by design; a strict
cross-worker cap needs coordination in the backend.

### Stuck tasks and replacement slots

Set `TaskTimeout` to bound a single task; when a task exceeds it, loses its lease
(a heartbeat extend fails), or is still running at `DrainTimeout`, the worker
marks it stuck:

```go
w := worker.New(b, &worker.Options{
	TaskTimeout:          30 * time.Second,
	MaxStuckReplacements: 2,
	TaskStuckHandler: func(info worker.TaskStuckInfo) {
		logger.Error("task stuck",
			"kind", info.Kind,
			"task", info.TaskID,
			"reason", info.Reason,
			"replacement_granted", info.ReplacementGranted,
			"max_replacements_reached", info.MaxReplacementsReached)
	},
})
```

- When `MaxStuckReplacements > 0`, a stuck task frees its worker slot early
  (bounded by the cap, per engine worker) so another task can run while the stuck
  goroutine unwinds. When the cap is reached no more slots are freed and the
  worker logs that a restart is recommended, so a supervisor can recycle the
  process.
- `TaskStuckInfo.Reason` is `timeout`, `lease lost`, or `drain timeout`.
- The handler may be called concurrently from task goroutines.

### Dashboard queue controls

If you serve `dashboard.NewServeMux`, pass the worker as `Options.QueueControl`
to expose runtime admission controls (wrapped by `Options.Auth` when set):

- `GET /api/queues/{queue}` — current paused and rate-limit state
- `POST /api/queues/{queue}/pause` and `/resume`
- `PUT /api/queues/{queue}/rate-limit` with `{"per_second": 5, "burst": 2}`
- `DELETE /api/queues/{queue}/rate-limit`

Without `QueueControl`, these routes return `501 Not Implemented`.

## Executing activities

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, 35, 12, nil, "test").Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

log.Println(r1)
```

From a workflow, call `workflow.ExecuteActivity` to execute an activity. The call returns a `Future[T]` you can await to get the result or any error it might return.

<div style="clear: both"></div>

### Executing activities on a specific queue

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
	Queue: "my-queue",
}, Activity1, 35, 12, nil, "test").Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

log.Println(r1)
```

<div style="clear: both"></div>

### Canceling activities

Canceling activities is not supported at this time.

## Timers

```go
t := workflow.ScheduleTimer(ctx, 2*time.Second)
_, err := t.Get(ctx)
```

You can schedule timers to fire at any point in the future by calling `workflow.ScheduleTimer`. It returns a `Future` you can await to wait for the timer to fire.

<aside class="notice">
    All timers must have either fired or been canceled before a workflow can complete. If the workflow function exits with pending timer futures an error will be returned.
</aside>

```go
t := workflow.ScheduleTimer(ctx, 2*time.Second, workflow.WithTimerName("my-timer"))
```

You can optionally name timers for debugging purposes.

### Canceling timers

```go
tctx, cancel := workflow.WithCancel(ctx)
t := workflow.ScheduleTimer(tctx, 2*time.Second)

// Cancel the timer
cancel()
```

There is no explicit API to cancel timers. You can cancel a timer by creating a cancelable context, and canceling that.

## Signals

```go
// From outside the workflow:
c.SignalWorkflow(ctx, "<instance-id>", "signal-name", "value")

func Workflow(ctx workflow.Context) error {
	// ...

	signalCh := workflow.NewSignalChannel[string](ctx, "signal-name")

	// Pause workflow until signal is received
	workflow.Select(ctx,
		workflow.Receive(signalCh, func(ctx workflow.Context, r string, ok bool) {
			logger.Debug("Received signal:", r)
		}),
	)

	// Continue execution
}
```

Signals are a way to send a message to a running workflow instance. You send a signal with `client.SignalWorkflow` (or `workflow.SignalWorkflow` from inside another workflow) and receive them with a `SignalChannel` created via `NewSignalChannel`.

<aside class="notice">
    Signals can only be delivered to active workflow instances. If a workflow instance has completed, `SignalWorkflow` will return a `engine.ErrInstanceNotFound` error.
</aside>

### Starting a workflow with a signal

`client.SignalWithStart` starts a workflow and delivers a signal in one atomic operation. If the instance already has an active execution, the signal is delivered to it and no new execution is started. If it has no active execution (it is new, or the previous run finished), a new execution is created and the signal is queued behind its start event. The call returns the execution that received the signal.

```go
instance, err := c.SignalWithStart(ctx,
    client.WorkflowInstanceOptions{InstanceID: "batch-42"},
    BatchWorkflow, []any{"input"},
    "start", "go",
)
```

The operation is atomic: either the execution and the signal are both visible or neither is. It requires a backend that implements `engine.WorkflowSignalWithStarter`; the PostgreSQL backend does. Other backends return `client.ErrSignalWithStartNotSupported` rather than falling back to a non-atomic create-then-signal.

### Signaling other workflows from within a workflow

```go
func Workflow(ctx workflow.Context) error {
	if _, err := workflow.SignalWorkflow(ctx, "sub-instance-id", "signal-name", "value").Get(ctx); err != nil {
		// Handle error
	}
}
```

You can also signal a workflow from within another workflow. This is useful if you want to signal a sub-workflow from its parent or vice versa.

## Executing side effects

```go
id, _ := workflow.SideEffect[string](ctx, func(ctx workflow.Context) string {
	return uuid.NewString()
}).Get(ctx)
```

Sometimes scheduling an activity is too much overhead for a simple side effect. For those scenarios you can use `workflow.SideEffect`. You can pass a func which will be executed only once inline with its result being recorded in the history. Subsequent executions of the workflow will return the previously recorded result.

## Executing sub-workflows

```go
func Workflow1(ctx workflow.Context, msg string) error {
	result, err := workflow.CreateSubWorkflowInstance[int](
		ctx, workflow.SubWorkflowOptions{}, SubWorkflow, "some input").Get(ctx)
	if err != nil {
		return errors.Wrap(err, "could not get sub workflow result")
	}

	logger.Debug("Sub workflow result:", "result", result)

	return nil
}

func SubWorkflow(ctx workflow.Context, msg string) (int, error) {
	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, 35, 12).Get(ctx)
	if err != nil {
		return 0, errors.Wrap(err, "could not get activity result")
	}

	logger.Debug("A1 result:", "r1", r1)
	return r1, nil
}
```

Call `workflow.CreateSubWorkflowInstance` to start a sub-workflow. The returned `Future` will resolve once the sub-workflow has finished.

<div style="clear: both"></div>

### Executing sub-workflows on a specific queue

```go
result, err := workflow.CreateSubWorkflowInstance[int](
	ctx, workflow.SubWorkflowOptions{
		Queue: "my-queue",
	}, SubWorkflow, "some input").Get(ctx)
if err != nil {
	return errors.Wrap(err, "could not get sub workflow result")
}
```

<div style="clear: both"></div>

### Canceling sub-workflows

Similar to timer cancellation, you can pass a cancelable context to `CreateSubWorkflowInstance` and cancel the sub-workflow that way. Reacting to the cancellation is the same as canceling a workflow via the `Client`. See [Canceling workflows](#canceling-workflows) for more details.

## Error handling

### Custom errors

```go
func handleError(ctx workflow.Context, logger log.Logger, err error) {
  var werr *workflow.Error
	if errors.As(err, &werr) {
    switch werr.Type {
      case "CustomError": // This was a `type CustomError struct...` returned by an activity/subworkflow
			logger.Error("Custom error", "err", werr)
			return
		}

		logger.Error("Generic workflow error", "err", werr, "stack", werr.Stack())
		return
	}

	var perr *workflow.PanicError
	if errors.As(err, &perr) {
    // Activity/subworkflow ran into a panic
		logger.Error("Panic", "err", perr, "stack", perr.Stack())
		return
	}

	logger.Error("Generic error", "err", err)
}
```

Errors returned from activities and subworkflows need to be marshalled/unmarshalled by the library so they are wrapped in a `workflow.Error`. You can access the original type via the `err.Type` field. If a stacktrace was captured, you can access it via `err.Stack()`. Example (see also `samples/errors`).

### Panics

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, "test").Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

var perr *workflow.PanicError
if errors.As(err, &perr) {
	logger.Error("Panic", "err", perr, "stack", perr.Stack())
	return
}
```

A panic in an activity will be captured by the library and made available as a `workflow.PanicError` in the calling workflow.

### Retries

> **Workflow**:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, "test").Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

log.Println(r1)
```

> **Activity**:

```go
func Activity1(ctx context.Context, name string) (int, error) {
	if name == "test" {
		// No need to retry in this case, the activity will aways fail with the given inputs
		return 0, workflow.NewPermanentError(errors.New("test is not a valid name"))
	}

	return http.Do("POST", "https://example.com", name)
}
```

With the default `DefaultActivityOptions`, Activities are retried up to three times when they return an error. If you want to keep automatic retries, but want to avoid them when hitting certain error types, you can wrap an error with `workflow.NewPermanentError`.

When a `FirstRetryInterval` is configured, retry delays are jittered by a deterministic
±10% (derived from the workflow's clock and attempt number), so retries from many
workflows don't fire in lockstep. The jitter is replay-stable. Tune the schedule with
`FirstRetryInterval`, `BackoffCoefficient`, `MaxRetryInterval`, and `RetryTimeout`.

```go
func Activity1(ctx context.Context, name string) (int, error) {
	// Current retry attempt
	attempt := activity.Attempt(ctx)

	return http.Do("POST", "https://example.com", name)
}
```

`activity.Attempt` returns the current attempt retry.

### Activity timeouts

Two opt-in timeouts bound how long an activity may run. Both default to zero
(disabled) and compose with `RetryOptions`:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
	RetryOptions:           workflow.DefaultRetryOptions,
	StartToCloseTimeout:    5 * time.Minute,  // per attempt
	ScheduleToCloseTimeout: 30 * time.Minute, // all attempts + backoff
}, Activity1, 35, 12).Get(ctx)
```

- **`StartToCloseTimeout`** bounds a single attempt. The activity's context is
  canceled when it elapses, and the attempt fails with a retryable
  `*workflow.TimeoutError`. The worker stops waiting even if the activity ignores
  its context, so a hung activity can no longer hold a task slot forever.
- **`ScheduleToCloseTimeout`** bounds the whole activity, including retries and
  retry backoff. Each attempt's deadline is clamped to the remaining budget; when
  the budget is spent the workflow receives a `*workflow.TimeoutError` and no
  further attempts are scheduled. It is derived from the deterministic workflow
  clock, so it replays identically.
- **`ScheduleToStartTimeout`** bounds how long the activity may sit in its queue
  before a worker starts it. When it elapses the attempt fails with a retryable
  `*workflow.TimeoutError` instead of running. This catches what a lease cannot:
  work that is never picked up because no worker consumes the queue, or the queue
  is rate limited or backed up.

```go
_, err := workflow.ExecuteActivity[int](ctx, options, Activity1).Get(ctx)

var timeoutErr *workflow.TimeoutError
if errors.As(err, &timeoutErr) {
	// the activity (or its retries) ran out of time
}
```

Timeout errors are retryable by default, so they interact with `RetryOptions`
like any other error: with retries enabled a timed-out attempt is retried until
`MaxAttempts`, `RetryTimeout`, or `ScheduleToCloseTimeout` is reached.

`ScheduleToStartTimeout` is measured from when the task became claimable, so it
needs a real wall-clock reference. In the `tester`, activities are dispatched
immediately, so it never fires on its own; use `tester.WithActivityQueueDelay` to
simulate a backed-up queue:

```go
tester := tester.NewWorkflowTester[string](wf, tester.WithActivityQueueDelay(2*time.Minute))
```

### Activity heartbeats (progress)

Long-running activities can report progress and confirm they still own their
task:

```go
func ImportActivity(ctx context.Context, rows int) error {
	for i := 0; i < rows; i++ {
		if err := importOne(ctx, i); err != nil {
			return err
		}

		// Persisted progress; also renews this activity's lease.
		if err := activity.Heartbeat(ctx, Progress{Done: i + 1, Total: rows}); err != nil {
			if errors.Is(err, activity.ErrLeaseLost) {
				return err // another worker owns this activity now; stop working
			}

			return err
		}
	}

	return nil
}
```

`activity.Heartbeat` writes the last value passed to it, so operators can see how
far a running activity got. It renews the activity's lease in the same write, and
it is throttled to at most one write per second — calling it in a tight loop is
safe and cheap.

`activity.ErrLeaseLost` is returned when the activity row is no longer owned by
this worker (its lease expired and another worker took it over). Activities
should stop doing work when they see it, rather than finishing work that will be
discarded.

Heartbeat details are stored per attempt and are not replayed into the next
attempt; they are diagnostics plus a liveness/ownership signal. They are cleared
when the activity completes (the row is deleted) and when a task is re-claimed,
so `heartbeat_at` always describes the current owner. Backends that do not
support heartbeats (and the `tester`) make `Heartbeat` a no-op.

### Poisoned workflows (quarantine)

The engine already fails a workflow for deterministic failures (panics, history-size
overruns, replay mismatches). A task that fails *before* producing a result — executor
construction, metadata/propagator, or replay-load errors — is retried indefinitely by
default. To bound that, opt into quarantine:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithMaxWorkflowTaskAttempts(5),
))
```

After that many consecutive task failures (graceful errors) or expired leases (a task
that crashes the worker and never returns), the instance is completed as failed with the
last error and marked `instances.quarantined = true`, so it stops being scheduled. The
counter resets on any successful completion, and cancellations never count. The default
is `10` (set it to `0` to disable), and only backends implementing
`engine.WorkflowTaskFailureRecorder` honor it. Quarantined instances are visible via
`diag` (`?state=quarantined`).

## `ContinueAsNew`

```go
wf := func(ctx workflow.Context, run int) (int, error) {
	run = run + 1
	if run > 3 {
		return run, workflow.ContinueAsNew(ctx, run)
	}

	return run, nil
}
```

`ContinueAsNew` allows you to restart workflow execution with different inputs. The purpose is to keep the history size small enough to avoid hitting size limits, running out of memory and impacting performance. It works by returning a special `error` from your workflow that contains the new inputs.

Here the workflow is going to be restarted when `workflow.ContinueAsNew` is returned. Internally the new execution starts with a fresh history. It uses the same `InstanceID` but a different `ExecutionID`.

If a sub-workflow is restarted, the caller doesn't notice this, only once it ends without being restarted the caller will get the result and control will be passed back.

## `select`

```go
var f1 workflow.Future[int]
var c workflow.Channel[int]

value := 42

workflow.Select(
	ctx,
	workflow.Await(f1, func (ctx workflow.Context, f Future[int]) {
		r, err := f.Get(ctx)
		// ...
	}),
	workflow.Receive(c, func (ctx workflow.Context, v int, ok bool) {
		// use v
	}),
	workflow.Default(func (ctx workflow.Context) {
		// ...
	})
)
```

Due its non-deterministic behavior you must not use a `select` statement in workflows. Instead you can use the provided `workflow.Select` function. It blocks until one of the provided cases is ready. Cases are evaluated in the order passed to `Select.

### Waiting for a Future

```go
var f1, f2 workflow.Future[int]

workflow.Select(
	ctx,
	workflow.Await(f1, func (ctx workflow.Context, f Future[int]) {
		r, err := f.Get(ctx)
		// ...
	}),
	workflow.Await(f2, func (ctx workflow.Context, f Future[int]) {
		r, err := f.Get(ctx)
		// ...
	}),
)
```

`Await` adds a case to wait for a `Future` to have a value.

### Waiting to receive from a Channel

```go
var c workflow.Channel[int]

workflow.Select(
	ctx,
	workflow.Receive(c, func (ctx workflow.Context, v int, ok bool) {
		// ...
	}),
)
```

`Receive` adds a case to receive from a given channel.

### Default/Non-blocking

```go
var f1 workflow.Future[int]

workflow.Select(
	ctx,
	workflow.Await(f1, func (ctx workflow.Context, f Future[int]) {
		r, err := f.Get(ctx)
		// ...
	}),
	workflow.Default(func (ctx workflow.Context) {
		// ...
	})
)
```

A `Default` case is executed if no previous case is ready to be selected.

## Testing Workflows

```go
func TestWorkflow(t *testing.T) {
	tester := tester.NewWorkflowTester[int](Workflow1)

	// Mock two activities
	tester.OnActivity(Activity1, mock.Anything, 35, 12).Return(47, nil)
	tester.OnActivity(Activity2, mock.Anything, mock.Anything, mock.Anything).Return(12, nil)

	// Run workflow with inputs
	tester.Execute(context.Background(), "Hello world")

	// Workflows always run to completion, or time-out
	require.True(t, tester.WorkflowFinished())

	wr, werr := tester.WorkflowResult()
	require.Equal(t, 59, wr)
	require.Empty(t, werr)

	// Ensure any expectations set for activity or sub-workflow mocks were met
	tester.AssertExpectations(t)
}
```

go-workflows includes support for testing workflows, a simple example using mocked activities.

- Timers are automatically fired by advancing a mock workflow clock that is used for testing workflows
- You can register callbacks to fire at specific times (in mock-clock time). Callbacks can send signals, cancel workflows etc.

## Testing Activities

```go
func Activity(ctx context.Context, a int, b int) (int, error) {
	activity.Logger(ctx).Debug("Activity is called", "a", a)

	return a + b, nil
}

func TestActivity(t *testing.T) {
	ctx := tester.WithActivityTestState(context.Background(), "activityID", "instanceID", nil)

	r, err := Activity(ctx, 35, 12)
	require.Equal(t, 47, r)
	require.NoError(t, err)
}
```

Activities can be tested like any other function. If you make use of the activity context, for example, to retrieve a logger, you can use `tester.WithActivityTestState` to provide a test activity context. If you don't specify a logger, the default logger implementation will be used.

## Removing workflow instances

```go
err = c.RemoveWorkflowInstance(ctx, workflowInstance)
if err != nil {
	// ...
}
```

`RemoveWorkflowInstance` on a client instance will remove that workflow instance including all history data from the backend. A workflow instance needs to be in the finished state before calling this, otherwise an error will be returned.

It removes only the stored data for that `(instance_id, execution_id)` — the instance row,
history, attributes, and any queued pending events/activities. It does not touch your
deployed workflow code or the worker's registry: the workflow remains registered and you
can start a new instance with the same ID once the record is gone. Other executions of
the same instance ID (e.g. ContinueAsNew predecessors) are separate rows and are not
affected.

<div style="clear: both"></div>

```go
err = c.RemoveWorkflowInstances(ctx, engine.RemoveFinishedBefore(time.Now().Add(-time.Hour * 24))
if err != nil {
	// ...
}
```

`RemoveWorkflowInstances` on a client instance will remove all finished workflow instances that match the given condition(s). Currently only `RemoveFinishedBefore` is supported.

### Automatically expiring finished workflow instances

Configure the built-in retention cleaner, which periodically removes finished
workflow instances older than the period:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithRetentionPeriod(7 * 24 * time.Hour),
	// optional; defaults to one hour
	engine.WithRetentionCleanInterval(time.Hour),
))
```

It periodically calls `RemoveWorkflowInstances(RemoveFinishedBefore(now - period))`.
Deletes are idempotent, so every worker may run it; the Postgres backend takes a
maintenance lock so one replica at a time performs the sweep.

## Scheduling workflows

The scheduler adds durable, cron- and interval-driven triggers. A schedule is stored in Postgres; when due it creates a workflow instance, which then runs through the normal worker flow. Because the trigger state lives in the database, the scheduler can run **embedded in a worker** or **standalone** in its own process.

```go
schedules := client.New(b).Schedules() // management only; does not start a loop

// Fixed interval ("schedule timer")
_, err := schedules.Create(ctx, client.ScheduleSpec{
	ID:       "cleanup",
	Workflow: CleanupWorkflow,
	Interval: 15 * time.Minute,
})

// Cron expression (5 fields, optional seconds field, or an @macro)
_, err = schedules.Create(ctx, client.ScheduleSpec{
	ID:       "report-daily",
	Workflow: ReportWorkflow,
	Cron:     "0 9 * * mon-fri",
	TimeZone: "America/New_York",
})
```

Exactly one of `Cron` and `Interval` must be set. Cron supports `*`, lists, ranges, steps, month/weekday names, `?`, and the macros `@yearly`, `@monthly`, `@weekly`, `@daily`, `@hourly`, and `@every <duration>`.

Embed the firing loop in a worker:

```go
w := worker.New(b, worker.WithScheduler(&worker.ScheduleOptions{
	PollInterval:  time.Second,
	LeaseDuration: 30 * time.Second,
	BatchSize:     50,
}))
```

Or run it standalone:

```go
sched, err := worker.NewScheduler(b, &worker.ScheduleOptions{PollInterval: time.Second})
if err != nil {
	panic(err)
}
if err := sched.Start(ctx); err != nil {
	panic(err)
}
defer sched.Stop()
```

Management methods on `*client.ScheduleClient`: `Get`, `List`, `Pause`, `Resume`, `Trigger`, `Delete`. Overlap (`OverlapSkip`/`OverlapAllow`) and catch-up (`CatchupNone`/`CatchupAll`) policies control what happens when the previous run is still active or fires were missed during downtime. Multiple scheduler processes are safe: due schedules are leased before firing, and firing advances `NextRunAt` with a compare-and-swap.

<aside class="notice">
    Schedules are stored via <code>engine.ScheduleStore</code>. The PostgreSQL backend implements it; <code>client.Schedules()</code> returns <code>client.ErrSchedulesNotSupported</code> (and <code>worker.NewScheduler</code> returns <code>worker.ErrSchedulesNotSupported</code>) for a backend that does not.
</aside>

See `docs/scheduler.md` for the full reference.

## Middleware and hooks

go-workflows has two optional extension points in the `middleware` package:

- `Middleware` wraps an operation. It receives the parameters and a `next`
  function; call `next` to continue, and run code before and/or after. Use it for
  metrics, tracing adapters, logging, and client-call retries.
- `Hook` observes committed events. It cannot veto, delay, or modify anything.
  Use it for event streams, metrics, and audit logs.

Configure client middleware with `client.WithMiddleware`, and worker middleware
and hooks through `worker.Options`. The first middleware is outermost. Client
middleware wraps create, cancel, signal, terminate, and remove; worker middleware
wraps workflow and activity task execution.

```go
type loggingMiddleware struct {
	middleware.MiddlewareBase
}

func (m *loggingMiddleware) ExecuteActivity(ctx context.Context, params *middleware.ActivityTaskParams, next func(context.Context) error) error {
	start := time.Now()
	err := next(ctx)
	// params.Err is the activity's error; params.Result is set only on success.
	// Record start, duration, params.Err, params.Result, ...
	return err
}

opts := worker.DefaultOptions
opts.Middlewares = middleware.Middlewares{&loggingMiddleware{}}
opts.Hooks = middleware.Hooks{
	middleware.HookFunc(func(ctx context.Context, ev *middleware.Event) {
		// ev.Instance, ev.Queue, ev.WorkflowName, ev.History are populated.
		// ev.History is an event that was just appended to history.
	}),
}

w := worker.New(b, &opts)
c := client.New(b, client.WithMiddleware(&loggingMiddleware{}))
```

Hooks are invoked only after a workflow task commits, never during replay, and
the same event is observed once as it is appended to history. Events committed by
the client (create, signal, cancel) and by activities are observed when the
workflow task moves them into history. Middleware and hooks must never change the
events a workflow produces; doing so would break deterministic replay. Embed
`middleware.MiddlewareBase` or `middleware.HookBase` so future additions do not
break your implementations.

## Logging

```go
b := postgres.New("localhost", 5432, "user", "password", "workflows", postgres.WithBackendOptions(engine.WithLogger(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug})))))
```

go-workflows supports structured logging using Go's `slog` package. `slog.Default` is used by default, pass a custom logger with `engine.WithLogger` when creating a backend instance.

### Workflows

```go
logger := workflow.Logger(ctx)
```

For logging in workflows, you can get a logger using `workflow.Logger`. The returned logger instance already has the workflow instance set as a default field.

### Activities

```go
logger := activity.Logger(ctx)
```

For logging in activities, you can get a logger using `activity.Logger`. The returned logger already has the id of the activity, and the workflow instance set as default field.

## Context Propagation

```go
type ContextPropagator interface {
	Inject(context.Context, *Metadata) error
	Extract(context.Context, *Metadata) (context.Context, error)

	InjectFromWorkflow(Context, *Metadata) error
	ExtractToWorkflow(Context, *Metadata) (Context, error)
}
```

In Go programs it is common to use `context.Context` to pass around request-scoped data. This library supports context propagation between activities and workflows. When you create a workflow, you can pass a `ContextPropagator` to the backend to propagate context values.

The `context-propagation` sample shows an example of how to use this.

## Tools

### Analyzer

`/analyzer` contains a simple [golangci-lint](https://github.com/golangci/golangci-lint) based analyzer to spot common issues in workflow code.

### Diagnostics Web UI

```go
m := http.NewServeMux()
m.Handle("/diag/", http.StripPrefix("/diag", templ.NewServeMux(b)))
go http.ListenAndServe("127.0.0.1:3000", m)
```

For investigating workflows, the package includes a server-rendered diagnostic web UI, served via `diag/templ.NewServeMux`. It reads directly from a `engine.Visibility`. If you need the underlying JSON API instead, `diag.NewServeMux` exposes it under `/api/`.

> **Security note:** the diagnostics UI and JSON API expose workflow inputs,
> results, and error payloads, and the UI can cancel/terminate/remove
> instances. They are **unauthenticated by default** — bind them to loopback
> (`127.0.0.1`) as above, or set `templ.Options.Auth` / `diag.Options.Auth`
> (or `dashboard.Options.Auth`) before serving them on any other interface.

It provides a simple paginated list of workflow instances. The list supports filters
(state, queue, workflow name) and a `quarantined` filter (`?state=quarantined`) for
dead-lettered instances:

<img src="./images/diag-list.png" width="700">

And a way to inspect the history of a workflow instance:

<img src="./images/diag-details.png" width="700">

The instance detail page also offers **Cancel**, **Terminate**, and **Remove** actions
(POST, with confirmation). Terminate requires a backend that implements
`engine.WorkflowTerminator`.

<aside class="warning">
The diagnostics UI and the <code>diag.NewServeMux</code> JSON API are unauthenticated, and
with the action buttons they can cancel, terminate, and remove instances. Mount them
behind your own authentication/authorization, or restrict them to an internal network —
do not expose <code>/diag</code> publicly.

State-changing UI actions are rejected unless the request is same-origin
(<code>Origin</code>/<code>Referer</code> host matches <code>Host</code>). For a custom
token/authorization check, use <code>diag/templ.NewServeMuxWithOptions</code> with an
<code>ActionGuard</code>; <code>AllowCrossOriginActions</code> disables the default
same-origin check only when an equivalent guard is in place.
</aside>

Because both `templ.NewServeMux` and `diag.NewServeMux` return an `http.Handler`, wrap them
with standard `net/http` middleware (this is *not* the workflow `middleware` package):

```go
func requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

mux.Handle("/diag/", http.StripPrefix("/diag", requireAuth(templ.NewServeMux(b))))
```

### Monitoring and alerts

Signals worth wiring up:

- `workflows.notify.listener.connected` (gauge) — `0` means wakeups are not flowing and
  workers fall back to polling.
- `workflows.notify.listener.reconnects` (counter) — listener churn / missed-wakeup windows.
- `workflows.workflow.task.failed` (counter) — task execution failures heading toward
  quarantine.
- Quarantined instances: `SELECT count(*) FROM instances WHERE quarantined;`.
- Backlog: `engine.GetStats` (per-queue active/pending) or the diag list filters.

Suggested alerts: a sustained rate of listener reconnects, a rising `workflow.task.failed`,
and a quarantined count that grows without operator action.


