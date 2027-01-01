---
title: Workflows & Activities
description: Plain Go functions for orchestration logic and side effects
---

# Workflows & Activities

The two building blocks of go-workflows:

- **Workflows** orchestrate the process. They are plain Go functions that must be *deterministic* — they can be interrupted and resumed on any process, replaying their history to restore state.
- **Activities** do the work. They are plain Go functions that may have side effects (HTTP calls, database writes) and are *automatically retried* on failure.

Both are written, registered, and executed as ordinary Go code — no DSL, no code generation, no external IDL.

## Writing workflows

```go
func Workflow1(ctx workflow.Context) error {
}
```

- The first parameter must be `workflow.Context`.
- Additional input parameters are allowed; they must be serializable (no channels, etc.) by the configured [Converter](#data-conversion).
- The function must return an `error`, and optionally one additional serializable result.

## Writing activities

```go
func Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}
```

- The first parameter must be a plain `context.Context`.
- Additional inputs and the optional result follow the same serialization rules.
- Activities are retried by default — make them idempotent. See [Error Handling & Retries](errors-retries.md).

## Registering with the worker

Workflows and activities must be registered on a worker before they can run. Names are inferred from the function name; you can also register with custom names and options.

```go
var b engine.Backend
w := worker.New(b, nil)

w.RegisterWorkflow(Workflow1)
w.RegisterActivity(Activity1)
```

### Registering activities on a struct

Activities can be methods on a struct — useful for shared state such as a database connection:

```go
type act struct {
	SharedState int
}

func (a *act) Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b + act.SharedState, nil
}

a := &act{SharedState: 12}
w.RegisterActivity(a)
```

Pass the method to execute it:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, a.Activity1, 35, 12).Get(ctx)
// r1 = 47 + 12 = 59
```

## Executing activities

From a workflow, `workflow.ExecuteActivity` schedules an activity and returns a typed `Future[T]`:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, 35, 12).Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

log.Println(r1)
```

Activities can be routed to a specific [queue](workers-queues.md):

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
	Queue: "my-queue",
}, Activity1, 35, 12).Get(ctx)
```

!!! note
    Canceling activities from workflow code is not supported at this time.

## Starting workflows

A client starts a workflow instance from inside or outside the worker process:

```go
c := client.New(b)

wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
	InstanceID: uuid.NewString(),
}, Workflow1, "input-for-workflow")
if err != nil {
	// ...
}
```

### Listing instances

`ListWorkflowInstances` pages through instances newest-first and supports filters. It requires a backend that implements `engine.Visibility` (PostgreSQL does).

```go
active := engine.WorkflowInstanceStateActive
instances, err := c.ListWorkflowInstances(ctx, engine.InstanceFilter{
	State:    &active,                             // active / continued / finished
	Queue:    "default",
	Metadata: map[string]string{"source": "batch"}, // JSONB containment
}, "", "", 50)
```

Filters: `State`, `Queue`, `WorkflowName` (substring), `FailedOnly`, `QuarantinedOnly`, and `Metadata` (all key/value pairs must match). Pagination is keyset-based (`created_at DESC, instance_id DESC`); pass the last row's `InstanceID`/`ExecutionID` as the `after` cursor. Metadata containment is backed by a GIN index.

## Composing worker and client in one process

There is no combined type in v2: a single-process app creates a `worker` for execution and a `client` for writes over the same backend.

```go
func main() {
	ctx := context.Background()

	b := postgres.New("localhost", 5432, "user", "password", "workflows")

	w := worker.New(b, nil)
	if err := w.RegisterWorkflow(MyWorkflow); err != nil {
		panic("could not register workflow: " + err.Error())
	}
	if err := w.RegisterActivity(Activity1); err != nil {
		panic("could not register activity: " + err.Error())
	}

	if err := w.Start(ctx); err != nil {
		panic("could not start worker: " + err.Error())
	}

	c := client.New(b)
	wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.NewString(),
	}, MyWorkflow, "input-for-workflow")
	if err != nil {
		panic("could not start workflow: " + err.Error())
	}

	result, err := client.GetWorkflowResult[string](ctx, c, wf, 5*time.Second)
	if err != nil {
		panic("error getting workflow result: " + err.Error())
	}

	fmt.Println("Workflow completed with result:", result)
}
```

Register workflows and activities **before** `Start`, so the first claimed task can resolve every function.

## `ContinueAsNew`

`ContinueAsNew` restarts workflow execution with fresh history, keeping history size small for long-lived ("infinite") workflows:

```go
wf := func(ctx workflow.Context, run int) (int, error) {
	run = run + 1
	if run > 3 {
		return run, workflow.ContinueAsNew(ctx, run)
	}

	return run, nil
}
```

Internally the new execution starts with a fresh history. It uses the same `InstanceID` but a different `ExecutionID`. If a sub-workflow is restarted, the caller doesn't notice — only when it ends without being restarted does the caller get the result.

By default, instances that complete via `ContinueAsNew` are retained per your [retention policy](retention.md); use `WithRemoveContinuedAsNewInstances()` to drop them immediately instead.

## Side effects

For one-off values that are too small to justify an activity, `workflow.SideEffect` runs a function once inline and records the result in history. Replays return the recorded result:

```go
id, _ := workflow.SideEffect[string](ctx, func(ctx workflow.Context) string {
	return uuid.NewString()
}).Get(ctx)
```

## `select`

Workflow code must not use Go's `select` statement (it is non-deterministic). Use `workflow.Select` instead — it blocks until one of the provided cases is ready, evaluated in the order passed:

```go
workflow.Select(
	ctx,
	workflow.Await(f1, func(ctx workflow.Context, f workflow.Future[int]) {
		r, err := f.Get(ctx)
		// ...
	}),
	workflow.Receive(c, func(ctx workflow.Context, v int, ok bool) {
		// use v
	}),
	workflow.Default(func(ctx workflow.Context) {
		// runs if no previous case is ready
	}),
)
```

- `workflow.Await` — wait for a `Future`
- `workflow.Receive` — receive from a `Channel`
- `workflow.Default` — non-blocking fallback

## Data conversion

Inputs and results are serialized by a `converter.Converter` (JSON by default). Provide a custom implementation with `WithConverter` when creating the backend — see the [converter sample](../samples/index.md#converter).

## Workflow info

Inside a workflow, `workflow.InstanceExecutionDetails` exposes information such as the current history length — see the [workflow-info sample](../samples/index.md#workflow-info).

## Related

- [Error Handling & Retries](errors-retries.md) — structured errors, panics, retries
- [Timeouts & Heartbeats](timeouts-heartbeats.md) — bounding activity duration
- [Workers & Queues](workers-queues.md) — routing tasks to queues
