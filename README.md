# Durable workflows using Go — PostgreSQL-centric fork

> **Fork notice.** This repository is a PostgreSQL-specialized fork of
> [`cschleiden/go-workflows`](https://github.com/cschleiden/go-workflows), maintained at
> [`denisaditya0/go-workflows`](https://github.com/denisaditya0/go-workflows). The **v2** module path is
> `github.com/denisaditya0/go-workflows/v2`; v2 regroups the public packages (`engine`,
> `postgres`, `middleware/chain`) without changing runtime semantics. The backend story is
> different from upstream: **PostgreSQL is the only backend**, and the storage layer has been
> extended with Postgres-specific features. See [What's different](#whats-different-from-upstream)
> below and the [releases page](https://github.com/denisaditya0/go-workflows/releases) for changes.

## Using this fork

v2 is a Go module major version, so the import path carries `/v2`:

```go
require github.com/denisaditya0/go-workflows/v2 v2.0.0
```

```bash
go get github.com/denisaditya0/go-workflows/v2
```

The v1 line remains available at `github.com/denisaditya0/go-workflows` (last release
`v1.31.0`). v2 changes import paths and package names only; workflow, activity, and backend
semantics are unchanged, and `engine` re-exports the shared nouns so most authoring code keeps
using the same identifiers.

The workflow model follows [Temporal](https://github.com/temporalio/temporal), [Cadence](https://github.com/uber/cadence), and Azure's [DTFx](https://github.com/Azure/durabletask); this fork is based on [`cschleiden/go-workflows`](https://github.com/cschleiden/go-workflows). See [`docs/background.md`](docs/background.md) for what carries over from upstream and what does not.

## What's different from upstream

This fork trades upstream's multi-backend flexibility for a single, well-understood,
feature-rich PostgreSQL backend.

- **PostgreSQL only.** The SQLite, MySQL, Redis, and in-memory/monoprocess backends have been
  removed. There is one backend: `postgres`. This keeps the storage layer focused and
  lets it use Postgres-specific features without a lowest-common-denominator abstraction.
- **Denormalized query columns on `instances`.** `workflow_name`, `input`, `result`, and `error`
  are promoted onto the `instances` row so common queries (lists, dashboards, result lookups)
  don't have to load and decode the full history blob. Workflow **inputs** are stored *solely* in
  the `input` column — the start-event history blob no longer duplicates them (replay sources
  inputs from the column).
- **ContinueAsNew lineage.** A `previous_execution_id` column records the predecessor execution of
  a continued workflow — a durable backward pointer, distinct from the `parent_*` sub-workflow link.
- **Duplicate-active-instance protection.** A partial unique index plus conflict-aware inserts
  prevent two *active* executions sharing one instance ID, while still allowing an ID to be reused
  once the prior run has finished (upstream #489).
- **Stricter validation.** Queue names and instance IDs are validated on create/register/spawn
  paths; `instance_id` is widened to `varchar(256)`.
- **Schema isolation.** `WithSchema(...)` runs the engine (migrations and all) inside a
  non-`public` Postgres schema.
- **Correctness fixes carried from upstream issues.** int64 precision on `any`-typed decode
  (#471) and tester timer/race fixes (#494, #481).
- **Durable scheduler.** Cron and fixed-interval schedules live in PostgreSQL and can run
  embedded in the worker or as a standalone process. See [`client.Schedules()`](client/schedule.go)
  and [`docs/scheduler.md`](docs/scheduler.md).
- **Lifecycle controls.** Opt-in quarantine for poisoned workflows — repeated graceful
  task failures *and* hard-crash loops (expired leases) — plus
  `client.TerminateWorkflowInstance` for forced stops and backend retention cleanup
  (`WithRetentionPeriod`).
- **Low-latency wakeups.** Opt-in PostgreSQL `LISTEN/NOTIFY` task notifications with
  automatic idle poll backoff and listener health metrics.

For the full design rationale, roadmap, and the explicit caveats behind these decisions, see
[`docs/decisions.md`](docs/decisions.md), [`docs/architecture.md`](docs/architecture.md), and
[`docs/developer-guide.md`](docs/developer-guide.md).

## Docs

Fork-specific backend behavior, design decisions, the scheduler, and release
notes live in the `docs/` directory and on the
[releases page](https://github.com/denisaditya0/go-workflows/releases). Start
with [`docs/tutorial.md`](docs/tutorial.md) for a hands-on walkthrough from
concepts to working code. For upstream background and references — and a note on
which upstream features are absent here — see [`docs/background.md`](docs/background.md).

## Simple example

### Workflow

Workflows are written in Go code. The only exception is they must not use any of Go's non-deterministic features (`select`, iteration over a `map`, etc.). Inputs and outputs for workflows and activities have to be serializable:

```go
func Workflow1(ctx workflow.Context, input string) error {
	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, 35, 12).Get(ctx)
	if err != nil {
		panic("error getting activity 1 result")
	}

	log.Println("A1 result:", r1)

	r2, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity2).Get(ctx)
	if err != nil {
		panic("error getting activity 1 result")
	}

	log.Println("A2 result:", r2)

	return nil
}
```

### Activities

Activities can have side-effects and don't have to be deterministic. They will be executed only once and the result is persisted:

```go
func Activity1(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}

func Activity2(ctx context.Context) (int, error) {
	return 12, nil
}

```

### Worker

The worker is responsible for executing `Workflows` and `Activities`, both need to be registered with it.

```go
func runWorker(ctx context.Context, mb engine.Backend) {
	w := worker.New(mb, nil)

	w.RegisterWorkflow(Workflow1)

	w.RegisterActivity(Activity1)
	w.RegisterActivity(Activity2)

	if err := w.Start(ctx); err != nil {
		panic("could not start worker")
	}
}
```

### Backend

The backend is responsible for persisting the workflow events. This fork uses a single [PostgreSQL](https://www.postgresql.org) backend.

```go
b := postgres.New("localhost", 5432, "user", "password", "workflows")
```

### Putting it all together

We can start workflows from the same process the worker runs in -- or they can be separate. Here we use the PostgreSQL backend, spawn a single worker (which then executes both `Workflows` and `Activities`), and then start a single instance of our workflow

```go
func main() {
	ctx := context.Background()

	b := postgres.New("localhost", 5432, "user", "password", "workflows")

	go runWorker(ctx, b)

	c := client.New(b)

	wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.NewString(),
	}, Workflow1, "input-for-workflow")
	if err != nil {
		panic("could not start workflow")
	}

	c2 := make(chan os.Signal, 1)
	signal.Notify(c2, os.Interrupt)
	<-c2
}
```
