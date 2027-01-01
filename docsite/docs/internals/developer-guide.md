# Developer Guide: structure & where to add things

This guide maps the codebase and tells you **where new code goes**. It reflects the
Postgres-only fork's layout. For *how execution works* (the flow/replay model), see
`architecture.md`; this doc is about *where things live* and *how to extend*.

## The layering rule (one direction)

```
public API        workflow/  activity/  client/  worker/  (+ workflow/executor contract)
   │ depends on
internal engine   internal/{workflowengine, activityengine, workerengine, systemworkflows,
   │                        command, workflowstate, sync, contextvalue,
   │                        continueasnew, signals, args, metrics, workflowerrors}
   │ depends on
shared leaf       internal/common/{fn, log}   and   engine/core/   (nouns)   and engine/metrics/keys
```

Rules:
- **Everything depends downward.** public → internal → `engine/core`. Never the reverse.
- **Internal must not import the public `workflow`/`activity`/`worker` packages** — use
  `engine/core` (or the `engine` aliases) for shared types (`engine.Queue`,
  `engine.WorkflowInstance`). Exceptions that *are*
  workflow-level code may import `workflow` (e.g. `internal/systemworkflows`,
  `internal/contextvalue`).
- **`internal/` is private** to this module; public packages are the supported API.

## Package map (by concern)

| Package | Role |
|---|---|
| `engine` | The `Backend` port, task/options types, and capability interfaces; aliases the nouns from `engine/core`. |
| `postgres` | The shipped adapter (`New`/`NewWithDB`). Split: `postgres.go` (ctor/migrate), `instances.go`, `workflow_tasks.go`, `activity_tasks.go`, `events.go`, `schedules.go`, `diagnostics.go`, `stats.go`. |
| `client` | Control plane: create/signal/cancel/query workflows. |
| `worker` | Public worker + options; assembles the internal workers. |
| `internal/schedulerengine` | Cron/interval claim+firing loop. Definitions are managed by `client.Schedules()`; persistence lives in `postgres/schedules.go`. |
| `workflow` | Workflow authoring API (deterministic primitives). |
| `activity` | Activity authoring helpers (`Logger`, `Attempt`). |
| `workflow/executor` | **Public contract** for the executor: `WorkflowExecutor`, `ExecutionResult`, `Cache`, `WorkflowHistoryProvider`. |
| `workflow/executor/cache` | Default LRU implementation of `executor.Cache`. |
| `registry` | Name → function lookup. |
| `engine/core` | Shared nouns: `WorkflowInstance`, `Queue`, state, limits. Re-exported by `engine`. |
| `internal/workflowengine` | The workflow replay engine (`NewExecutor`, `ExecuteTask`, event handlers, coroutine wrapper). |
| `internal/activityengine` | Activity executor + activity state. |
| `internal/workerengine` | The poll/dispatch loop (`poller`, `dispatcher`, `handle`) + the per-type workflow/activity task workers. |
| `internal/systemworkflows` | Library-shipped system/maintenance workflows (e.g. expiration). |
| `internal/command` | Command state machine: one file per command type (`ScheduleActivityCommand`, …). |
| `internal/workflowstate` | In-memory workflow execution state (`WfState`): futures, pending commands, replay flag, signal channels. |
| `internal/sync` | Deterministic coroutine/channel/future/selector runtime. The determinism core. |
| `internal/contextvalue` | Typed context keys (converter, registry, propagators). |
| `internal/workflowerrors` | Serializable error envelope (`FromError`/`ToError`, retryability). |
| `internal/args`, `internal/common/fn` | Reflection helpers for function args/names. |
| `internal/common/log`, `engine/metrics/keys`, `internal/metrics` | Logging keys, public metric names, metrics client. |
| `diag` | Diagnostics/introspection (+ web UI). |

The `schedules` table is created by migration `000006_schedules`; its persistence lives in `postgres/schedules.go`, the definition/management API in `client.Schedules()`, and the firing loop in `internal/schedulerengine` (started by `worker.NewScheduler` or the worker).

## Where to add X

**A new workflow primitive** (like `workflow.Sleep`): add the public API in
`workflow/` (deterministic — no wall clock/rand/IO). If it needs to emit an event,
add a `command` in `internal/command` (new file, embed `command`, add
`var _ Command` assertion, implement `Execute`), add the `EventType` in
`engine/history/history.go` (append at the end — values are positional/persisted),
add attributes + a case in `engine/history/serialization.go`, and a handler in
`internal/workflowengine` (`executeEvent` switch).

**A new activity helper** (like `activity.Attempt`): add to `activity/`; read from
`internal/activityengine.ActivityState`. Activities are plain Go — no determinism
rules.

**A new client operation**: add to `client/`; implement by calling `backend` methods.
If it needs a new backend capability, add it to the `Backend` interface
(`engine/backend.go`) and implement in `postgres` (+ mock).

**A new backend method**: add to the `Backend` interface, implement in
`postgres` (pick the right file: instances/workflow_tasks/activity_tasks),
update the generated mock at `engine/mock/mock.go`, and add a conformance test in `internal/backendtest`.

**A schema change**: add a NEW migration file under
`postgres/db/migrations` (never edit an existing one). See
`fix-duplicate-active-instances.md` for an example (partial unique index).

**A new worker tuning option**: add to `worker/options.go`
(`WorkflowWorkerOptions`/`ActivityWorkerOptions`), thread it into
`internal/workerengine` via `WorkerOptions`.

**Metrics / log fields**: add constants in `engine/metrics/keys` /
`internal/common/log`.

## Conventions established in this fork

- **Engine packages are suffixed `...engine`** (`workflowengine`, `activityengine`,
  `workerengine`) so they never collide with the public `workflow`/`activity`/`worker`
  packages. New internal engine-level packages should follow this.
- **Interface → implementation links are explicit**: add
  `var _ Iface = (*impl)(nil)` next to each implementation (grep `var _ ` to find seams).
- **Public contract vs internal engine**: when an internal engine must expose a type
  to users (like `executor.Cache`), keep the *contract* in a public package and the
  *implementation* in `internal/...engine` (see `workflow/executor` ↔
  `internal/workflowengine`).
- **Determinism**: anything that runs inside a workflow (including interceptors, once
  added) must be deterministic. External/non-deterministic work goes in an activity.
- **Migrations are append-only**; event-type enum values are positional and persisted —
  never reorder them.
- **Verify every change**: `go build ./...`, `go vet ./...`, `go test -short ./...`;
  run `postgres` tests with Postgres up (`cp .env.example .env`, set
  `POSTGRES_PASSWORD`, then `docker compose up -d`).


## Worker ↔ queue ↔ registry contract (important)

The **queue lives in the backend** (shared, durable); the **registry is per-worker**
(in-memory). They are decoupled — the engine does **not** enforce that a worker which
polls a queue has registered the workflows/activities that get routed to that queue.

**Contract (operator's responsibility):** every worker that polls a queue MUST
register all workflows and activities that can be routed to that queue — including the
*signatures* of activities/sub-workflows that its workflows merely *schedule* (even if
a different worker executes them).

**Why it matters:** tasks are claimed from the shared queue via `SELECT ... FOR UPDATE
SKIP LOCKED`, so **whichever worker's poller wins** runs the task. If that worker's
registry lacks the entry, you get `"workflow/activity not found"`. With multiple
competing pollers this surfaces as an apparently sporadic failure — it is **not** a
backend bug, it is a worker/queue/registry misconfiguration.

**Do:**
- One worker per queue (or a consistent set), each registering everything for its
  queue(s). See `samples/queues` — note its comment: *"This worker won't actually
  execute Activity2, but it still needs to be aware of its signature since the workflow
  processed by this worker will schedule it."*
- Complete all registration **before** calling `Start`.

**Don't:**
- Run two workers on the **same** queue with **different** registrations.
- Schedule an activity/sub-workflow onto a queue whose worker didn't register it.

**Future enforcement (not yet implemented):** binding registration to queues — i.e.
registering a workflow/activity *for a specific queue* so the engine can validate at
`Start` (or warn at dispatch) that a worker serving a queue covers everything routed to
it. This would turn the current implicit contract into an enforced one. The natural
home is the **registration** API (`registry` + `worker.Register*`).
