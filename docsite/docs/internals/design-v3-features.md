# go-workflows v3.0.0 — Deep Feature Design

Status: **proposal for discussion** (no code written).
Written: 2027-01-03. Companion to `docs/design-v3.md` (storage/port redesign) and
`docs/handoff-roadmap.md` (release train). This document is the **feature
architecture**: what v3 keeps, recombines, redesigns, and borrows from the wider
workflow ecosystem — while staying **Go + PostgreSQL, embedded, no external
orchestrator**.

---

## 0. Scope of this document

| Document | Covers |
|---|---|
| `docs/design-v3.md` | Port boundary (`RawEvent`), storage schema, blob offload, leases, migration cutover |
| **this file** | Feature set, feature redesigns, cross-framework survey, priorities, API sketches |
| `docs/handoff-roadmap.md` | v2.3 / v2.4 / v2.5 bridge releases before v3 |

---

## 1. Design principles

1. **One library, one database, one codebase.** Every feature is Go code +
   Postgres rows. No external orchestrator process, no message broker, no
   server-side SDK protocol.
2. **The determinism boundary is sacred.** Only workflow code is replayed;
   everything else (activities, client, scheduler, triggers) is at-least-once.
3. **Features are events and payloads.** If a feature can be expressed as a
   new event type + a payload + a query/claim rule, it belongs in the engine.
   It must not need a new daemon.
4. **Composition over invention.** New primitives are combinators over existing
   ones (futures, channels, `workflow.Select`, activities, timers, signals).
5. **Every feature is testable in-process** via the `tester` (mock clock,
   activity mocks) — no Postgres needed for the deterministic half.
6. **Do not borrow what changes the deployment model.** No visual/BPMN DSL, no
   connector marketplace, no polyglot workers, no hosted control plane.

---

## 2. Cross-framework feature landscape

Sources consulted (public docs, Dec 2026 – Jan 2027): Temporal / Cadence,
Restate, Hatchet, Inngest, Trigger.dev, Conductor (OSS), AWS Step Functions,
Azure Durable Functions / DTFx, DBOS, Windmill, Dapr Workflow, Camunda/Zeebe,
Argo Workflows, Cloudflare Workflows, Vercel Workflow SDK, Prefect/Dagster.
(River is a job queue, not a workflow engine; Temporal and Cadence are the
baseline reference.)

### 2.1 What other engines have that v2 does not

| Area | Feature | Seen in | v2 state | v3 target |
|---|---|---|---|---|
| Message passing | **Queries** (read-only, synchronous, no history) | Temporal, Cadence, Restate | — | **v3.0** |
| Message passing | **Updates** (sync write, validated, durable result) | Temporal, Cadence | — | **v3.0** |
| Message passing | Signals (async write) | all | ✅ | keep + dedupe/cap |
| Message passing | **Awakeables** (one-shot callback token) | Restate | — | v3.1 |
| Message passing | **Durable promises** (named, resolve-once) | Restate | — | v3.1 |
| Versioning | **Patching / GetVersion** (history markers) | Temporal, DBOS | — (side-by-side only) | **v3.0** |
| Composition | **Saga / compensation** helper | Temporal, Dapr, Camunda, Conductor | manual | **v3.0** |
| Composition | **Map / Parallel fan-out helpers** | Inngest, Hatchet, Step Functions | manual | **v3.0** |
| Composition | **DAG declarative helper** | Hatchet, Step Functions, Windmill, Argo | — | v3.1 |
| Composition | Parent-close policy for child workflows | Temporal, Cadence | cancel only | **v3.0** |
| Reliability | **Workflow ID reuse policy** | Temporal, Cadence | active-only dedupe | **v3.0** |
| Reliability | **Dead-letter requeue** (quarantine → requeue) | Conductor, Restate | quarantine only | **v3.0** |
| Reliability | Activity cancellation via heartbeat | Temporal, Cadence | not supported | v3.1 |
| Reliability | Workflow / run timeouts | Temporal, Cadence, Conductor | task timeout only | v3.1 |
| Flow control | **Priority queues** | Inngest, Hatchet, Argo | — | **v3.0** |
| Flow control | **Concurrency keys + limits** | Hatchet, Inngest, Restate | queue rate limit only | **v3.0** |
| Flow control | **Worker slots / slot cost** | Hatchet | max-parallel only | v3.1 |
| Flow control | **Fair scheduling** per key | Hatchet, Inngest | — | v3.1 |
| Flow control | **Debounce / batch / singleton / throttle** | Inngest, Trigger.dev | — | v3.1 (event triggers) |
| Flow control | Worker labels / affinity | Hatchet, Windmill | queues only | v3.2 |
| Triggers | **Event-driven triggers** | Inngest, Windmill, Conductor, Step Functions | schedules only | v3.1 |
| Triggers | Schedules (cron/interval) | all | ✅ | redesign (cap, overlap, backfill) |
| Data | **Payload offload to blobs** | Trigger.dev, Inngest (S3) | inline | **v3.0** |
| Data | Payload encryption / codec | Temporal (codec server) | — | v3.1 |
| Data | **Search attributes / memo** | Temporal, Cadence | `Metadata` (jsonb) | **v3.0** formalize |
| Data | Keyed state / virtual objects | Restate, Durable Entities | pattern only | not core (pattern docs) |
| Operations | Pause / resume a workflow | Conductor, Restate | queue pause only | v3.1 |
| Operations | Rerun / restart from failure | Conductor, DBOS Conductor | — | v3.2 |
| Operations | **OpenTelemetry tracing** | Temporal, Cadence, Restate | — | **v3.0** (`middleware/otel`) |
| Operations | Live event stream (SSE) | Inngest, Trigger.dev, Conductor | — | v3.1 |
| Operations | **Lineage / execution chain view** | DBOS Conductor, Temporal UI | v2.5 plan | **v3.0** |
| Operations | CLI (`workflowctl`) | Temporal, Conductor, Windmill | — | v3.1 |
| Operations | Multi-tenancy / namespaces | Temporal, Inngest, Conductor | — | v3.2 |
| Tooling | Workflow analyzer | — (unique to this fork) | ✅ | keep + new rules |
| Tooling | In-process tester | — (unique to this fork) | ✅ | extend to queries/updates |

### 2.2 What we deliberately do **not** borrow

- BPMN / visual workflow designers (Camunda, Zeebe) — the code *is* the workflow.
- Connector marketplaces / built-in LLM/MCP/HTTP task types (Conductor, Windmill)
  — applications do that in activities; the engine stays domain-neutral.
- Polyglot worker protocols (Temporal, Conductor, Restate, Step Functions) —
  Go only, in-process.
- External broker integrations (Kafka/MQTT/RabbitMQ) — Postgres only.
- Hosted control planes / cloud offerings (DBOS Conductor, Trigger.dev cloud) —
  the dashboard + CLI are the control plane.
- Code generation from languages (Cadence Java/C# clients) — no.

---

## 3. Feature taxonomy (the v3 map)

```
Authoring        workflow funcs · activities · futures · select · signals · timers
                 sub-workflows · side effects · continue-as-new · GetVersion/patch
                 Map/Parallel · Saga · DAG (v3.1)

Message passing  Signals (write, async) · Queries (read, sync) · Updates (write, sync)
                 Awakeables (v3.1) · Promises (v3.1)

Reliability      retries/backoff/jitter · timeouts · heartbeats · quarantine
                 dead-letter requeue · ID reuse policy · activity cancel (v3.1)

Flow control     queues · rate limits · concurrency keys · priority
                 worker slots (v3.1) · fairness (v3.1) · debounce/batch (v3.1)

Scheduling       durable cron/interval schedules · catch-up cap · overlap
                 event triggers (v3.1) · backfill (v3.1)

State & data     payload offload (blobs) · quotas · search attributes · memo
                 payload encryption (v3.1)

Operations       dashboard · diag UI · lineage · queue controls · metrics
                 OpenTelemetry (v3.0) · SSE stream (v3.1) · CLI (v3.1) · pause (v3.1)
```

---

## 4. Detailed feature designs

### 4.1 Execution & authoring (kept, with additions)

Unchanged from v2: plain-Go workflow functions, activities (free functions or
struct methods), typed generic futures, `workflow.Select`/`Await`/`Receive`/
`Default`, `workflow.SideEffect`, `workflow.ScheduleTimer`, `ContinueAsNew`,
sub-workflows, cancellation via contexts, context propagation, middleware/hooks.

Additions in v3.0:
- `workflow.GetVersion(ctx, changeId, min, max) int` — deterministic patching (§4.2).
- `workflow.Map` / `workflow.Parallel` — bounded fan-out helpers (§4.4).
- `workflow.NewSaga(ctx)` — LIFO compensation helper (§4.4).
- `SubWorkflowOptions.ParentClosePolicy` — `Cancel|Terminate|Abandon` (default
  `Cancel`, matching today).
- `workflow.NamedSignalChannel` / signal dedupe option on `SignalWorkflow`.

Authoring remains the same; **no change** to `workflow.Context`, `Future[T]`,
`Channel[T]`.

### 4.2 Versioning & patching (Temporal-style, DBOS-style)

Problem: any change to workflow code that alters the sequence of commands
breaks replay for in-flight executions. Today the answer is "side-by-side
deployments + queues".

v3 adds **deterministic patching** in workflow code:

```go
func Workflow(ctx workflow.Context, in Input) error {
    if workflow.GetVersion(ctx, "add-third-step", workflow.DefaultVersion, 2) >= 2 {
        // new code path
    } else {
        // legacy path for in-flight executions
    }
    ...
}
```

Semantics (same model as Temporal):
- On first encounter (not replaying past it), the runtime appends a
  `PatchMarker{ChangeID, Version}` history event and returns `max`.
- On replay, if the marker exists, return its recorded version; if absent,
  return `min`.
- Markers are cheap: one small event, no payload (or a tiny header).
- `min = workflow.DefaultVersion = -1` means "not patched".

Client/worker **worker versioning by queue** still works (route old code to
old queue, new code to new queue) and composes with patching.

New analyzer rule: a workflow call site using `GetVersion` must use a string
literal change ID (stable across deploys).

### 4.3 The message-passing trio: Signals, Queries, Updates

v2 has signals only. v3 completes the Temporal-style trio:

| | Signal | Query | Update |
|---|---|---|---|
| Reads state | no | **yes** | **yes** |
| Changes state | yes | no | **yes** |
| Returns a value | no | **yes** | **yes** |
| Caller waits | no | **yes** | **yes** |
| Recorded in history | yes | **no** | yes (accepted + completed) |
| Handler can block | yes | **no** | yes (within concurrency limits) |

**Signals** (existing): `client.SignalWorkflow`, `workflow.NewSignalChannel`.
v3 change: optional `SignalWithStart` already atomic; add a per-signal
`SignalOptions{ID}` for idempotent delivery (dedupe on `(instance, signal_id)`).

**Queries** (new):

```go
// workflow side — registered before the workflow blocks; read-only
workflow.SetQueryHandler(ctx, "progress", func(ctx workflow.Context) (Progress, error) {
    return progress, nil
})

// client side
q, err := client.New(b).QueryWorkflow(ctx, instance, "progress")
// typed variant: client.QueryWorkflowWithInput[Progress](ctx, instance, "progress", args...)
```

Storage/execution design:
- A query is an **ephemeral request row** (`queries` table or a lightweight
  `pending_workflow_queries` row with `id`, `instance_id`, `execution_id`,
  `name`, `input`, `created_at`, `expires_at`), *not* a history event.
- The worker claims the query when it next processes the instance (a query
  wakes the poller via LISTEN/NOTIFY, same channel as task-ready).
- The query handler runs against the **replayed head state** (replay the
  execution to the end of history, run handler, no commands recorded, no
  commit). If the executor is pinned/cached, it runs immediately against the
  cached state.
- Response is written to a `query_results` row (or returned via a
  `QueryResultReceived` wakeup to the waiting client); the client polls/waits
  with a timeout and returns the handler's value or error.
- Queries never mutate state: the analyzer flags `ExecuteActivity` /
  `ScheduleTimer` inside a query handler; a runtime guard panics/fails the
  query if a command is issued during the handler.
- Queries on finished instances: served from the stored final state if a
  query handler exists and the execution is not deleted (Temporal allows
  queries on completed workflows).

**Updates** (new):

```go
// workflow side
workflow.SetUpdateHandler(ctx, "add-item", func(ctx workflow.Context, item Item) (Cart, error) {
    // validate + mutate workflow state
    return cart, nil
})

// client side — waits for handler result
cart, err := client.New(b).UpdateWorkflow[Cart](ctx, instance, "add-item", item)
```

Semantics:
- `UpdateRequested` is written as a **pending event** (like a signal) with a
  client-supplied `request_id` (idempotency key).
- The workflow task consumes it, runs the handler; the handler's result/error
  is recorded as `UpdateCompleted` / `UpdateRejected` and the client gets it
  via a notification or a short poll.
- Update handlers are serialized per execution (a workflow runs one task at a
  time); an optional `MaxConcurrentUpdates` is a backend option.
- Validators: `workflow.SetUpdateValidator(name, fn)` runs before the update
  enters the history; rejection returns an error to the client without a
  history event.
- The client call is **durable**: if the caller dies, the update is still
  processed; a retry with the same `request_id` is a no-op and returns the
  stored result.

Testing: `tester` gets `tester.Query(name, args...)` and `tester.Update(name,
args...)` helpers; assert query results mid-run and update side effects.

### 4.4 Orchestration patterns

All are **pure workflow-code helpers** (no new backend machinery).

**`workflow.Map` / `workflow.Parallel`** — bounded fan-out/fan-in:

```go
results, err := workflow.Map(ctx, items,
    func(ctx workflow.Context, item Item) (Result, error) {
        r, err := workflow.ExecuteActivity[Result](ctx, opts, Process, item).Get(ctx)
        return r, err
    },
    workflow.WithParallelism(8),
    workflow.WithFailFast(false), // collect all errors
)
```

- Implemented with futures + `workflow.Select` + an internal semaphore
  (channel) — deterministic because all work is scheduled from workflow code.
- Works for activities **and** sub-workflows (generic `fn(ctx, item)`).
- Returns results in input order, aggregates errors (`errors.Join`-style).

**`workflow.NewSaga`** — compensation stack:

```go
saga := workflow.NewSaga(ctx)
saga.AddCompensation(ReleaseInventory, orderID)   // register BEFORE forward call
if err := workflow.ExecuteActivity[any](ctx, opts, ReserveInventory, orderID).Get(ctx); err != nil {
    if cerr := saga.Compensate(workflow.NewDisconnectedContext(ctx)); cerr != nil {
        return errors.Join(err, cerr)            // partial compensation is visible
    }
    return err
}
```

- LIFO execution in a disconnected context, each compensation is an activity
  call with its own retry policy.
- Reports which compensations succeeded/failed (Temporal-style partial
  compensation visibility).
- Analyzer rule: `AddCompensation` should precede the corresponding forward
  call (linter warning only).

**DAG helper (`workflow/dag`, v3.1)** — declarative DAG on top of the primitives
(Hatchet/Step Functions style) for ETL/RAG pipelines where the graph is known
up front: nodes with dependencies, parent output → child input wiring, parallel
independent nodes, or-groups, per-node retry/timeout, no cycles (validated at
definition time).

**Chaining (existing `middleware/chain`)**: promote from best-effort in-process
hook to a **durable outbox** (`pending_handoffs` row written in the same
transaction as the terminal event; a worker drains it). Keeps the same API.
v3.0 if the port rework makes it cheap; otherwise v3.1.

### 4.5 Reliability

Kept from v2: retry policies (jittered ±10%, replay-stable), permanent errors,
`activity.Attempt`, three activity timeouts (StartToClose, ScheduleToClose,
ScheduleToStart), heartbeats (lease renewal + `ErrLeaseLost`), quarantine
(`WithMaxWorkflowTaskAttempts`), `TaskStuckHandler`, stuck-task replacement
slots, drain timeout.

Additions:

- **Workflow ID reuse policy** (Temporal-style) on `WorkflowInstanceOptions`:

```go
client.WorkflowInstanceOptions{
    InstanceID: "order-1",
    ReusePolicy: client.ReusePolicyRejectDuplicate, // or AllowDuplicate, TerminateIfRunning
}
```

  Backend maps it in `CreateWorkflowInstance` against the existing unique active
  index: `RejectDuplicate` → `ErrInstanceAlreadyExists`; `AllowDuplicate` (only
  for terminal instances) → new execution; `TerminateIfRunning` → terminate
  active + create.

- **Dead-letter requeue**: `client.RequeueQuarantined(ctx, instance)` resets
  `quarantined=false`, `task_failure_count=0`, `task_rescue_count=0`, state
  `Active`, and re-enqueues the pending task. Operator tool + dashboard button.

- **Activity cancellation via heartbeat** (v3.1): workflow cancels a scope →
  backend sets `activities.cancel_requested = true`; `activity.Heartbeat` sees it
  and returns `activity.ErrCanceled`; the activity's context is canceled by the
  worker (a local poll of the cancel flag piggybacked on the heartbeat timer).
  Matches Temporal's "cancel on heartbeat" model without worker-to-worker RPC.

- **Workflow / run timeouts** (v3.1): `WorkflowExecutionTimeout` /
  `WorkflowRunTimeout` on instance options → a timeout event scheduled at start
  with `visible_at`; when due, the workflow task raises `Error{Type:
  "WorkflowTimeout"}` / cancels the context.

- **Per-signal dedupe** (`SignalOptions.ID`, §4.3): idempotent delivery.

### 4.6 Flow control & admission

Kept: queues, per-queue activity rate limits (token bucket at claim time),
runtime pause/resume, `SetActivityRateLimit`, `MaxParallel*Tasks`,
`WorkflowBatchSize`/`ActivityBatchSize`, adaptive polling, task notifications.

Additions in v3.0:

- **Priority** — `ActivityOptions.Priority` and workflow instance
  `Priority` (default 0). New `priority` column on `activities` and `instances`;
  claim order becomes `ORDER BY priority DESC, id ASC`. Aging is out of scope
  (documented); dashboard shows priority.

- **Concurrency keys** — `ActivityOptions.ConcurrencyKey` (string). A backend
  option `ConcurrencyLimits map[string]int` (name → max concurrent) or dynamic
  `worker.Options.ConcurrencyLimits`; claim skips tasks whose key is at limit.
  Implemented with a `concurrency_key` column + partial index on
  `activities(concurrency_key) WHERE locked_until IS NOT NULL` and a
  count guard in the claim transaction (or an atomic `concurrency_slots` row
  when limits are shared across queues). Cross-worker correctness comes from
  the same transaction as the claim.

- **Worker slots / slot cost** (v3.1, Hatchet-style) — `worker.Options.Slots`
  plus `ActivityOptions.SlotCost`; a claim only runs when slots are free.

- **Per-key rate limits / fair scheduling** (v3.1) — rate limit by
  `ConcurrencyKey` (e.g. per tenant); round-robin claim per key.

- **Debounce / batch / singleton** (v3.1) — implemented at the **trigger**
  layer (§4.7), not in the worker: Inngest semantics (debounce = one run per
  quiet window with the latest event; batch = many events → one run;
  singleton = only one active per key).

### 4.7 Scheduling & triggers

Kept: durable cron/interval schedules, overlap `Skip|Allow`, catch-up
`None|All`, pause/resume/trigger/delete, multi-process leasing.

v3.0 redesign:
- `ScheduleSpec.MaxCatchupRuns` (stateless cap; 0 = unlimited) — carried from
  the v2.4 plan.
- `Overlap: BufferOne | CancelOther` (enum already reserved).
- Backfill API: `sched.Backfill(ctx, id, from, to)` (v3.1).
- Fencing + database-time leases for schedule claims (from `design-v3.md`).

v3.1: **Event-driven triggers** (Inngest/Windmill/Conductor style):
```go
// declarative trigger stored in Postgres
triggers.Create(ctx, engine.TriggerSpec{
    Event:    "order.created",
    Workflow: OrderWorkflow,
    Flow:     engine.TriggerFlow{Debounce: 5 * time.Second, Concurrency: 10},
})
// publish from anywhere
client.PublishEvent(ctx, "order.created", payload)
```
- `triggers` table + `PublishEvent` inserts a `trigger_events` row; a drainer
  applies debounce/batch/singleton/concurrency, then creates workflow instances
  with deterministic IDs. Multi-process safe via the same lease model.

### 4.8 State, data & visibility

- **Payload offload** — from `design-v3.md` (BlobStore + envelope). This is the
  data-plane centerpiece for RAG/large inputs.
- **Payload quotas** — count logical bytes (`raw_size`) for signals, history
  and per-execution totals.
- **Payload encryption / codec** (v3.1) — a `converter.Converter` decorator
  with an `Encryptor`/`Decryptor` (Temporal codec-server equivalent); keys managed
  by the application. Envelope stays untouched (encrypt the body only).
- **Search attributes & memo** (v3.0):
  - `WorkflowInstanceOptions.SearchAttributes map[string]any` — **indexed**
    (jsonb + GIN, the existing `Metadata` promoted); filterable via
    `InstanceFilter.Search`.
  - `WorkflowInstanceOptions.Memo map[string]string` — opaque, not indexed.
  - `workflow.UpsertSearchAttribute(ctx, key, value)` (v3.1) — history event +
    projection onto `instances`.
  - Dashboard list filters use search attributes.
- **Keyed state / virtual objects** — NOT a core primitive. Document the pattern:
  `instance_id = key`, signals for messages, queries for reads, single active
  execution per key enforced by the existing unique active index. (Restate-style
  virtual objects would change the execution model; out of scope.)

### 4.9 Operations & observability

- **Lineage / execution chain** (v2.5 + v3): `GET /api/instances/{id}/executions`,
  prev/next links for `ContinueAsNew`; `client.GetExecutionLineage`.
- **OpenTelemetry middleware** (`middleware/otel`, v3.0): spans for workflow
  tasks, activities, client calls; trace context propagated via the existing
  `ContextPropagator`; attributes: workflow/activity name, instance id, attempt.
- **Dashboard/diag enhancements**: search-attribute filters, priority display,
  concurrency-key view, dead-letter requeue action, pause/resume, blob-ref badge
  on large payloads (resolved through the backend), SSE live history stream
  (v3.1).
- **CLI (`workflowctl`)** (v3.1): `list`, `get`, `signal`, `query`, `update`,
  `cancel`, `terminate`, `requeue`, `schedule list|create|pause|resume|trigger`,
  `queue pause|resume|rate-limit`. Talks to the same backend via `client` (or
  the dashboard JSON API).
- **Pause / resume an instance** (v3.1): `instances.paused` boolean; claim skips
  paused; cancel/terminate unaffected.
- **Multi-tenancy** (v3.2): `tenant` column + queue prefixing; optional
  per-tenant quotas. Not in v3.0.

---

## 5. Storage additions summary

| Feature | Schema / storage change |
|---|---|
| Queries | `queries` (id, instance, execution, name, input, state, result, error, expires_at) + index on pending |
| Updates | `events` rows (type `UpdateRequested`/`UpdateCompleted`/`UpdateRejected`) + `request_id` dedupe index |
| `GetVersion` patch | new history event type `PatchMarker` (tiny, no payload) |
| ID reuse policy | no schema (read state before insert; optional terminate path) |
| Requeue quarantine | no schema (reset counters + state) |
| Priority | `activities.priority int`, `instances.priority int`; claim ORDER BY |
| Concurrency keys | `activities.concurrency_key text`; partial index; limit map in options (v3.0) or `concurrency_limits` table (v3.1) |
| Worker slots | no schema (worker-local; slot cost on `activities` if needed v3.1) |
| Search attributes / memo | `instances.metadata` already jsonb; add `instances.memo` jsonb |
| Event triggers (v3.1) | `triggers`, `trigger_events` tables |
| Awakeables / promises (v3.1) | `awakeables` (token, instance, execution, state, value) or event-based |
| Pause/resume (v3.1) | `instances.paused boolean default false` |
| Activity cancel (v3.1) | `activities.cancel_requested boolean` |
| Payload encryption (v3.1) | none (converter decorator) |

Note: the storage redesign in `design-v3.md` (single `events` table, envelope
bodies, blob store, lease tokens) is assumed here.

---

## 6. Prioritisation

### v3.0.0 — "complete the model" (breaking, ships with the storage redesign)
Must-have (all in this document):
1. Port/storage redesign from `design-v3.md` (raw events, `events` table, blob offload, lease tokens, DB time).
2. Message-passing trio: **Queries** + **Updates** (+ signal dedupe).
3. **GetVersion / patching**.
4. **Saga** + **Map/Parallel** helpers; `ParentClosePolicy`.
5. **ID reuse policy** + **dead-letter requeue**.
6. **Priority** + **concurrency keys**.
7. **Schedules**: catch-up cap, overlap `BufferOne|CancelOther`.
8. **Search attributes / memo** formalized.
9. **OpenTelemetry** middleware; dashboard lineage.
10. Error-returning constructors, no panics; options value types (from v2.4 plan).
11. Analyzer rules for the new primitives (query read-only, patch IDs, saga ordering).

### v3.1.0 — "the ecosystem" (additive)
Event triggers (debounce/batch/singleton/throttle), awakeables/promises,
worker slots/slot cost, per-key rate limits/fairness, activity cancellation via
heartbeat, workflow/run timeouts, DAG helper, durable chain outbox, payload
encryption, upsert search attributes, pause/resume, SSE stream, `workflowctl`,
scheduler backfill.

### v3.2.0 — "scale & tenancy" (additive)
Multi-tenancy/namespaces, rerun/restart from failure, worker labels/affinity,
quota enforcement per tenant, advanced visibility.

---

## 7. Risks and open questions

1. **Queries cost.** Replaying to the head per query is expensive for long
   histories; plan: cached/pinned executor, optional state snapshot event
   (v3.1) for O(1) queries.
2. **Update concurrency.** Serialized per execution by design (same as a task);
   document latency and add `MaxConcurrentUpdates` blocking semantics only if
   needed.
3. **Concurrency-key contention.** Counting running rows per key inside the
   claim transaction can hot-spot. Mitigate with a `concurrency_slots` row per
   key (atomic counter) if the count query shows contention.
4. **Priority starvation.** No aging in v3.0; document that high-priority
   floods can starve low priority, or add aging optionally.
5. **Patching discipline.** `GetVersion` is a contract: change IDs must be
   stable and old branches kept while old executions exist. Analyzer + docs
   must make this hard to get wrong.
6. **Event triggers vs schedules.** Two trigger systems can overlap; keep
   event triggers in the same worker loop/lease model as schedules and share
   the flow-control config type.
7. **Schema churn.** Query/update/trigger tables are additive; keep migration
   numbering strict and additive-only on the v2 bridge line.
8. **Scope creep.** Everything in §6 v3.0 must ship with the storage rewrite
   or slip to v3.1; do not let v3.0 grow beyond the list above.

---

## 8. One-line summary

v3 completes the **Temporal-grade message model** (queries, updates, patching,
search attributes), adds the **orchestration helpers** every other engine ships
(saga, map, parent-close policy, lineage), and folds **flow control** (priority,
concurrency keys) and **observability** (OTel, lineage) into the same
Postgres-only, plain-Go core — while the storage redesign in `design-v3.md`
handles large payloads and multi-container safety.
