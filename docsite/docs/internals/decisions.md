# Decisions & notes

Running record of design decisions and findings for the Postgres-only fork.

## v2 package map: engine is the port, engine/core is the noun leaf

**Decision (v2.0.0).** `backend` became `engine`, `core` became `engine/core`, and the
adapter moved to top-level `postgres`. `engine/core` stays a separate package because
`engine` imports `engine/history` and `engine/history` imports the nouns; putting both in
`engine` is an import cycle. `engine` re-exports the nouns (`Queue`, `WorkflowInstance`,
`Metadata`, state, limits, validation) as aliases, so callers can depend on `engine` alone.

Other moves: `backend/postgres` → `postgres` (`New` / `NewWithDB`), `backend/test` →
`internal/backendtest`, `chain` → `middleware/chain`, the generated mock → `engine/mock`
(tests use a `mockbackend` alias), and `activitytester` merged into `tester`. Removed:
`worker.WorkflowOrchestrator` (compose `client.New` + `worker.New` instead),
`PrepareWorkflowQueues` / `PrepareActivityQueues` (always no-ops), and
`WorkflowTask.CustomData`.

**Why now.** The module moved to `/v2`, so the import graph could be reset once while the
only consumer was a stale v1 app. Runtime semantics (claim/lease, replay, schedules,
retention, metrics) are unchanged; the parity, conformance, and arch suites pin them.

**Deferred to 2.1:** internalizing `registry`, merging `activity` into `workflow`, merging
`dashboard` + `diag` into one console surface, and shrinking `workflow/executor` to types
only.

## SignalWithStart: an atomic capability, not a Backend method

**Decision (v2.1.0).** `client.SignalWithStart` is backed by an optional
`engine.WorkflowSignalWithStarter` capability (PostgreSQL implements it), not by a new method
on `engine.Backend`: adding to the public interface would break every custom backend in a
minor release. Semantics: if the instance has an active execution, append the signal to it and
return that execution; otherwise insert a new execution with the start event, append the
signal behind it, and return the new execution. `createInstance` uses `INSERT ... ON CONFLICT
DO NOTHING` so a concurrent create can fall through to the signal path without aborting the
transaction, and the active row is locked (`resolveActiveExecution`) before the pending-signal
cap check and insert. Middleware coverage is an optional
`middleware.SignalWithStartMiddleware` interface, so `middleware.Middleware` does not grow.

Backends that do not implement the capability return `client.ErrSignalWithStartNotSupported`;
there is no silent two-step fallback, because that would lose atomicity.

## Batch control-plane helpers: bounded fan-out, per-item outcomes

**Decision (v2.2.0).** Batch operations over many instances (`BatchSignalWorkflow`,
`BatchCancelWorkflowInstances`, `BatchTerminateWorkflowInstances`,
`BatchRemoveWorkflowInstances`) are client helpers that fan out the existing
single-instance calls with bounded concurrency (`DefaultBatchConcurrency = 8`, tunable
with `WithBatchConcurrency`) and return one `BatchResult` per input in input order. Each
item is independent and is not part of one transaction: some items can succeed while
others fail, and existing client middleware wraps every item because every item goes
through the single-instance method. If any item fails, the call returns all results plus
a `*BatchError` that aggregates the failures and supports `errors.Is`/`errors.As`.

Batch signal validates the signal name and converts the argument once before any item
runs; a validation or conversion error fails the call with no results. Cancel, terminate,
and remove report a nil instance as an item error instead of panicking. Terminate on a
backend without `engine.WorkflowTerminator` reports `engine.ErrNotSupported` per item.
Items not yet started when the context is canceled fail with `ctx.Err()`.

**Why client-side helpers.** No new method on `engine.Backend` (custom backends keep
compiling), no new optional capability to implement, and no schema change. The
single-instance operations already carry backend-specific locking, idempotency, and
middleware semantics; a set-based Postgres batch write would duplicate those rules and
still could not make a multi-instance request atomic across separate instance rows. If
profiling later shows round-trip cost dominates, an optional backend batch capability can
be added behind the same client API without changing callers.


## Serialization: converter, jsonb, gob

**Current state.** The only converter is JSON: `converter.DefaultConverter = &jsonConverter{}`
(`backend/converter/json.go`), which is `encoding/json` producing `[]byte`. All
workflow/activity inputs, results, and event attributes are JSON bytes stored in
`bytea` columns (`attributes.data`, `instances.metadata`).

**Why `bytea`.** `bytea` stores arbitrary bytes, so the storage layer is
**serializer-agnostic** — the converter could be JSON, protobuf, or gob. The engine
never queries inside payloads, so it never needed structured storage.

**What protobuf / gob are.** Alternative converter formats (neither implemented
here):
- **gob** — Go's built-in binary format. Fast, Go-only, no cross-language reads.
- **protobuf** — cross-language binary format (what Temporal uses). Compact, fast.
- Both produce **binary that is not valid JSON**, so a `jsonb` column would reject
  them. **jsonb and gob/protobuf are mutually exclusive.**

### Decision: DEFER jsonb and gob (revisit with performance data)

- **bytea → jsonb** — would enable querying *inside* payloads (GIN indexes, reports /
  searchable attributes, roadmap #26). Trade: couples storage to JSON (loses
  serializer-agnosticism). Safe *for this fork* because only the JSON converter
  exists. **Not done yet** — add only when there is a concrete need to query payloads.
  - If/when done: likely **only `instances.metadata`** (small, filterable for
    reports) + a **GIN index**, kept **flat** (River-style — a shallow search-attribute
    object, not deeply nested), and **leave `attributes.data` as bytea** (large event
    payloads, rarely queried inside). Use a `USING convert_from(data,'UTF8')::jsonb`
    cast in a new migration; verify Go read/write (pgx accepts `[]byte` for jsonb).
- **JSON → gob** — faster/smaller binary, Go-only. Mutually exclusive with jsonb.
  **Not done** — decide only after measuring (JSON vs gob) with the `bench/` utility.

**How to get the data:** `bench/` runs real workloads against Postgres and reports
timings; use it to compare JSON vs gob and bytea vs jsonb before committing to either.

### Fix: int64 precision loss in `any` decode (#471)

`jsonConverter.From` now uses `json.Decoder` with `UseNumber()`. Reproduced bug
(see `backend/converter/json_test.go`): decoding a large int64 (> 2^53) into an
`interface{}` target with plain `json.Unmarshal` coerced the number to `float64`,
losing precision (`9007199254740993` → `9007199254740992`). This affected any
`any`-typed decode: `GetWorkflowResult[any]`, `ExecuteActivity[any]`, `any` signal
channels, workflow inputs.

With `UseNumber()`, numbers decoded into `interface{}` become `json.Number` (a
string) instead of `float64`, preserving full precision. Decoding into a concrete
numeric type (e.g. `int64`) was always lossless and is unaffected.

**Behavior change / caveat:** code that type-asserts an `any`-decoded number as
`x.(float64)` will now get a `json.Number` and panic. Callers who need the numeric
value from an `any` result should use `v.(json.Number).Int64()` / `.Float64()`, or —
preferred — use the **typed** API (`GetWorkflowResult[int64]`,
`NewSignalChannel[int64]`), which decodes losslessly and avoids `json.Number`
entirely. For this JSON-only fork the correctness win is worth it.

## Schema column limits (varchar) and validation

The initial schema uses fixed-width `varchar`:

| Column | Limit | Source | Overflow risk |
|---|---|---|---|
| `instance_id` | varchar(128) | **user-supplied** (`WorkflowInstanceOptions.InstanceID`) or UUID | **Yes** — long dedup-derived IDs could exceed 128 |
| `queue` | varchar(128) | **user-supplied** queue name | Low (see below) |
| `execution_id`, `event_id`, `activity_id` | varchar(128) | internally generated UUIDs (36) | No |
| `worker` | varchar(64) | `"worker-"+UUID` (43) | No |
| `parent_instance_id`/`parent_execution_id` | varchar(128) | derived from parent | mirrors instance_id |

**Does the code enforce these?** Finding (verified by grep):
- **`instance_id`: NOT validated in Go.** No length check in `client.CreateWorkflowInstance`
  or `createInstance`. An ID longer than 128 chars fails at the **database** with a raw
  `value too long for type character varying(128)` error, not a clean validation error.
  This matters for the dedup-by-InstanceID pattern (IDs built from business data, e.g.
  `order-<id>-child-<key>`, can grow long).
- **`queue`: `engine.ValidQueue` exists** (regex `^[a-zA-Z0-9_-]{4,31}$`, caps length at
  31) but appears **not called** on the create path — so queue names also rely on the
  DB's 128 limit in practice.

**InstanceID follow-up: DONE.** `instance_id`/`parent_instance_id` widened to
varchar(256) (migration 000003) and `engine.ValidateInstanceID` (max 256) is called in
`client.CreateWorkflowInstance` and `workflow.SpawnWorkflow`. See
`fix-instance-id-length.md`.

## Deferred schema findings (known, harmless, not yet fixed)

Audit of all column types. None of these are correctness/overflow bugs today; listed
so they are not lost.

- **`pending_events.sequence_id` is unused (confirmed).** It is written as a
  placeholder (pending events have no assigned sequence ID) and read into
  `event.SequenceID`, which the executor then overwrites via `nextSequenceID()`. Only
  `history.sequence_id` is load-bearing (ordering + `MAX(sequence_id)` replay
  checkpoint). The column exists only because `insertEvents`/scan SQL is shared between
  `pending_events` and `history`. Removing it means un-sharing that hot insert/read
  path — deferred (low value, determinism-adjacent, needs careful testing).
- **`sequence_id` / `schedule_event_id` are `bigserial`** but hold explicitly-set
  values, not DB-generated ones. They should be `bigint`; `bigserial` creates unused
  sequence objects. Cosmetic type smell — deferred.
- **`parent_schedule_event_id` is `numeric`** while sibling event-id columns are
  `bigint`/`bigserial`. Inconsistent and heavier than needed. Cosmetic — deferred.
- **`queue` varchar(128): `engine.ValidQueue` NOW WIRED.** Validation (regex
  `^[a-zA-Z0-9_-]{4,31}$`) is called in `client.CreateWorkflowInstance` (after the
  empty→default substitution), on `worker` `WorkflowQueues`/`ActivityQueues` at
  construction (panics, matching existing registration-error behavior), and on
  non-empty `SpawnWorkflow`/`CreateSubWorkflowInstance` queues. NOTE: this is a
  **behavior change** — queue names outside 4–31 chars or with illegal characters are
  now rejected (previously they reached the DB). `default`/`_system_` and the existing
  sample/test queues all pass.
- **`worker` varchar(64): user-settable via `WithWorkerName`, unvalidated.** Default
  `"worker-"+UUID` (43) fits; a custom name > 64 would overflow at the DB. Low risk.
- **`metadata` / `data` are `bytea`** (unbounded) — no width risk; see the jsonb/gob
  section above.
- **`event_type` is `int`** holding a positional enum (1–19); not a width risk but the
  values must not be reordered (persisted wire format).


## Investigation: "sporadic workflow/activity not found" (Postgres)

**Reproduced** (two workers polling the same queue with separate registries; the
workflow registered on only one): 20/30 instances failed with "workflow not found" —
whichever worker won the SKIP LOCKED race ran the task, and the one without the
registration failed it.

**Root cause: worker↔queue↔registry inconsistency, NOT the Postgres backend.** The
queue is shared in the backend; the registry is per-worker. The engine doesn't enforce
that a worker polling a queue has registered what's routed there. Real multi-poller
concurrency (the only mode this fork supports) exposes the inconsistency immediately.

**Done:** documented the contract in `developer-guide.md` (worker must register
everything for the queues it polls; see `samples/queues`), which already demonstrates
the correct per-queue pattern.

**Deferred (the real enforcement):** bind registration to queues so the engine can
validate coverage at `Start` / warn at dispatch. Lives at the registration layer.
Until then, "not found" is a `PermanentError` — a transient misroute permanently fails
the workflow; making it retryable (with a cap) is a possible robustness follow-up.

## Roadmap: deferred improvements (captured, not started)

- **Workflow determinism analysis (standalone analyzer).** The
  `analyzer/` package (custom Go analyzer for workflow non-determinism:
  `time.Now`, `rand`, `map` iteration, goroutines, `select` in workflow code)
  is active: CI builds the `goworkflows` binary and runs it over the
  repository on every push, and `make test-analyzer` runs its tests. The
  golangci-lint *plugin* path was retired in v1.31.0: `golangci-lint custom`
  clones the linter source, which CI runners cannot do, and `buildmode=plugin`
  does not run on Windows. Standalone execution is the single supported path.
  Motivation: non-determinism in a
  workflow makes replay fail, and the symptom is nasty — the worker process stays up
  and keeps polling, but the affected workflow never advances (task fails to complete
  on every attempt), so the app silently stalls while looking healthy.
- **Stuck-workflow visibility (#381).** Add max-workflow-age / stuck detection to stats
  so a workflow stalled in a replay/non-determinism failure loop is observable
  (alertable) instead of silently halting.
- **diag state correctness (#469).** `diag` lists a Failed workflow as "Completed":
  `GetWorkflowInstances` derives `state=Finished` from `completed_at != nil` without
  distinguishing failed/canceled. Fix the state derivation in `diag/`.

## Tester issues #481 and #436

- **#481 (FIXED): race → TM_WallClock for instant mocked activities.** The activity
  goroutine decremented `runningActivities` in a `defer`, which ran after it had
  already pushed its completion callback. `newTimerMode` could then read
  `runningActivities > 0` for an already-finished activity and wrongly pick wall-clock
  mode, stalling timers until the test timeout ("workflow blocked?"). Fix: decrement
  `runningActivities` inside the completion callback (which runs on the main loop,
  synchronized with `newTimerMode`), not in the goroutine defer. Matches the
  reporter's suggested fix.
- **#436 (DEFERRED, documented limitation): tester doesn't detect pending ACTIVITY
  futures on completion.** Reproduced: a workflow that returns while an activity future
  is pending does NOT surface "workflow completed, but there are still pending
  futures". Root cause (per maintainer): `ExecuteActivity` spawns an internal retry
  coroutine that outlives the workflow function's return, so the executor doesn't mark
  the workflow completed-with-pending-futures until the activity resolves. The
  maintainer's candidate fix (mark completion on workflow-function exit) breaks several
  existing tester tests and touches executor completion/determinism semantics — too
  risky to force. Left as a documented limitation with a skipped test
  (`Test_PendingActivityFutureOnCompletion`). Note: production behavior is correct (the
  workflow does eventually complete); this is a test-fidelity gap only.

## Roadmap: rewrite diag as Go html/template (replace embedded React)

**Status: done.** The React SPA (`diag/app/`) and its embedded build have been
removed. The diagnostics UI is served by `diag/templ.NewServeMux`, and
`diag.NewServeMux` now exposes only the JSON API under `/api/`.

Replace the current `diag` UI (a prebuilt React SPA embedded via `//go:embed
app/build`, served by `diag.NewServeMux` with a JSON `/api/`) with a **server-rendered
`html/template`** UI. Rationale: we own the fork; Go templates need no npm/React
toolchain or embedded build step, are easy to extend, and can use richer Postgres
queries directly.

Scope / notes for later:
- Keep `diag.Backend` (GetWorkflowInstances / GetWorkflowInstance / GetWorkflowTree /
  GetStats) as the data source, or extend it with Postgres-native queries for new
  views (filter by state/queue/age, search metadata once jsonb lands, etc.).
- Server-render pages (instance list, instance detail + history, sub-workflow tree,
  stats) with `html/template`; drop `diag/app/` (React source) and the embedded build.
- **Folds in #469** (Failed workflow shown as "Completed"): the current bug is that
  `GetWorkflowInstances` derives `state=Finished` from `completed_at != nil` without
  distinguishing failed/canceled. A rewrite should derive the real outcome (failed vs
  succeeded vs canceled) — either from the final history event or a dedicated outcome
  column — so the list shows the correct status from the start.
- Candidate new features: stuck-workflow view (ties to #381), per-queue dashboards,
  retention/cleanup controls, re-run/terminate actions (ties to #196).

## Built-in schedules (durable cron/interval) — implemented

Goal: replace an external cron package in the app worker with scheduling built into
the engine, so recurrence survives restarts. See `docs/scheduler.md` for the user
reference and `scheduler/` for the implementation.

### Reference designs (how the big engines do it)

**River (closest model — Postgres queue):**
- `PeriodicJob` with a `schedule`: either `PeriodicInterval(d)` or a cron schedule.
- Cron is **not built-in** — River reuses `robfig/cron/v3`'s `Schedule` interface
  (its `PeriodicSchedule` == cron's `Schedule`). So "cron" = plug in `robfig/cron`.
- `RunOnStart: true` → also enqueue once when a node becomes leader.
- Periodic insertion is done by the **cluster leader**, which holds the schedule
  **in memory** → the schedule **resets across restarts/elections** (free tier).
- **Durable periodic jobs** (run times persisted, guaranteed across restart/election)
  are **River Pro (paid)**. So DB-backed durability is the paid differentiator.
- Overlap: combine periodic + **unique jobs** (e.g. a 24h unique interval) so a
  duplicate isn't enqueued while one is pending.

**Temporal / Cadence (schedules as first-class objects):**
- A Schedule is a durable server-side object (created once with a cron/interval +
  target workflow); Cadence runs "a durable internal scheduler workflow that fires
  your target on each tick, surviving restarts".
- **Overlap policy** (what to do if the previous run is still going): `Skip` (default),
  `BufferOne`, `BufferAll`, `CancelOther`, `TerminateOther`, `AllowAll`.
- **Catchup window**: after downtime, which missed ticks to run (bounded) vs skip.
- Lifecycle: pause/unpause, update, backfill, inspect — without touching workflow code.

### Design chosen for this fork

Schedules are **durable rows**, not a self-rescheduling workflow. Each schedule
lives in a `schedules` table and stores its own `next_run_at`, so recurrence does not
depend on any single workflow execution surviving (no `ContinueAsNew`-based loop to
cope with). This mirrors River's durable tier and Temporal's Schedule object, and it
lets the scheduler run **embedded** in a worker or **standalone** in its own process.

| Concern | Decision |
|---|---|
| Trigger types | Fixed `Interval` **and** cron (5/6 fields + `@macro`s). Cron is parsed by a small dependency-free parser in `scheduler/cron.go`. |
| Durability | Trigger state (`next_run_at`, `last_run_at`, `num_fired`) is persisted. A fire creates a normal workflow instance. |
| Multi-process safety | `ClaimDueSchedules` leases rows with `SELECT ... FOR UPDATE SKIP LOCKED`; `AdvanceSchedule` is a compare-and-swap on `next_run_at`. Deterministic instance IDs (`<scheduleID>-<base36 unixNano>`) make a post-crash retry idempotent. |
| Overlap | `OverlapSkip` (default) / `OverlapAllow`. |
| Catch-up | `CatchupNone` (default) / `CatchupAll` (one missed occurrence per tick, in order). |
| Lifecycle | `Create`/`Update`/`Delete`/`Get`/`List`/`Pause`/`Resume`/`Trigger` on `*scheduler.Scheduler`. |
| Determinism note | Next-fire calculation uses the wall clock (`clock.Clock`), **not** `workflow.Now`, because the scheduler runs outside workflow code. This is safe: the engine only sees the resulting instance/schedule state. |
| Multi-replica | Safe by construction: the lease + CAS means any number of scheduler processes can run at once; only one fires a given occurrence. No leader election required. |

Public surface: `engine.Schedule`, `engine.ScheduleStore` (implemented by the
Postgres backend), and the `scheduler` package (`New`, `Start`/`Stop`,
management methods, `ScheduleSpec`). Workers opt in with `worker.WithScheduler(...)`
and can expose the embedded scheduler via `w.Scheduler()`.

### Migration path

- Migration `000006_schedules` adds the table plus the partial due-index.
- An app-level external cron can be retired by creating a `Schedule` per cron entry;
the scheduler loop takes over firing.

## Roadmap: denormalize initial input + final result onto `instances`

**Goal:** make a workflow's **initial input** and **final result** readable without
loading its full event history and decoding every attribute blob. Today a report or
the diag list must fetch all `history`/`attributes` rows for an instance and decode
each blob just to find the `WorkflowExecutionStarted` inputs and the
`WorkflowExecutionFinished` result. Denormalize those two (head + tail) onto the
`instances` row.

**Scope — common fields only, NOT a full attribute spread.** Do not explode the
polymorphic per-event attributes into columns (19 event types, sparse/ugly, and the
payloads are opaque base64-of-JSON anyway — see the payload-nesting note). Only
promote the small, useful head/tail values.

**Proposed columns on `instances`:**
- `input bytea NULL` — the start event's `Inputs` (the initial workflow input).
- `result bytea NULL` — the final result payload (NULL until Finished).
- `error ...` (optional) — the failure, so failed vs succeeded is distinguishable.
  This also **fixes #469** (diag showing Failed as "Completed") and lets the UI show
  the outcome without reading history.

**Write points (already have the values, just copy the payload bytes):**
- `input`: set in `createInstance` from `ExecutionStartedAttributes.Inputs` (known at
  create time).
- `result`/`error`: set in `CompleteWorkflowTask` when state → Finished (from the
  complete-workflow command / `WorkflowExecutionFinished`).
- Values are already serialized `payload.Payload` ([]byte), so storing them is a copy,
  no new encoding. (If jsonb lands later, these could be jsonb for queryability — but
  note the payload is base64-of-JSON today; see payload-nesting note.)

**Nuances / decisions:**
- **ContinueAsNew:** each execution gets its own input; a new execution row carries its
  own `input` — correct per-execution semantics.
- **Failed workflows:** "result" for a failure is really the error — store `error`
  separately rather than cramming it into `result`.
- **Storage cost:** inputs/results are duplicated (also in `attributes`). Deliberate
  denormalization for read speed; usually fine, note for large payloads.
- **Core change:** migration (new nullable columns; backfill optional) + write-path
  edits in `createInstance` and `CompleteWorkflowTask` + a query/diag surface to expose
  them. Bounded but touches the engine — do with a design pass + tests, and as a new
  migration (append-only).

**Reference:** matches how Temporal/River surface a small amount of structured
head/tail info without forcing a full-history read; payloads themselves stay opaque.

### Phased plan (agreed)

- **Phase 1 — promote + KEEP (duplicate):** add `input`/`result` (+ optional `error`)
  columns on `instances`, populated at `createInstance` / `CompleteWorkflowTask`. The
  history blobs are unchanged; the engine keeps replaying from history exactly as
  today. These columns are a pure fast read path for reports/diag. Low risk, additive,
  test first. Storage duplication (the two payloads) is the accepted cost.
- **Phase 2 — remove the duplication (single source of truth):** only after Phase 1 is
  solid. Strip inputs/result from the history blobs and make all readers source them
  from the new columns. **CAUTION — this touches replay:**
  `handleWorkflowExecutionStarted` reads `ExecutionStartedAttributes.Inputs` on every
  replay to re-invoke the workflow; the completed result flows to parent sub-workflow
  awaits and `GetWorkflowResult`. Removing them from history means replay/result
  sourcing must read the columns instead, history is no longer self-contained, and the
  shared insert/scan path needs event-type-specific handling. Determinism-critical;
  do with a careful design pass + full replay tests, and keep Phase 1 as the fallback.
- **Alternative to Phase 2 (no duplication, no redesign):** instead of de-duplicating,
  make diag/report queries fetch only the start + finish events (by event type) rather
  than the full history — a query optimization that keeps a single source of truth
  (the blobs) without new columns. Consider this before committing to Phase 2's risk.

### Phase 2 — IMPLEMENTED for inputs (prove-first, incremental)

Done on `feature-postgres`:
- **Step 1 — source inputs from the column (blob still written).** `GetWorkflowInstanceHistory`
  and `GetWorkflowTask` overwrite the `WorkflowExecutionStarted` event's `Inputs` from the
  `instances.input` column after the result set is consumed (`injectPromotedInput`). The
  executor is unchanged — it receives a fully-populated `ExecutionStartedAttributes` and
  cannot tell the source. Proven by a **divergence test** (`Test_Promote_InputSourcedFromColumn`):
  blob=21, column overwritten to 5, workflow returns 10 — the column is genuinely the source,
  not a no-op. (An earlier in-loop query on the same tx caused `driver: bad connection`; fixed
  by injecting after the rows are closed.)
- **Step 2 — stop writing inputs into the blob (column is the sole copy).** `stripStartInputs`
  returns a shallow copy of the start event with `Inputs=nil` for serialization only (the
  caller's event is never mutated). Applied at both write sites: `CreateWorkflowInstance` and
  the sub-workflow/continuation path in `CompleteWorkflowTask`. Proven by
  `Test_Promote_InputStrippedFromBlob`: the persisted start-event blob has empty `Inputs`, the
  column has them, the result is still correct (replay from column), other blob fields (Name)
  survive, and `RemoveWorkflowInstance` still works. Conformance suite + e2e simple/sub-workflow
  all green.

**Scope + caveats:**
- **Terminal result + error de-duplicated (DONE).** The `WorkflowExecutionFinished` event's
  `Result`/`Error` are sourced from `instances.result`/`instances.error` on read
  (`injectPromotedResult` in `GetWorkflowInstanceHistory`/`GetWorkflowTask`) and stripped from
  the blob on write (`stripFinishedResult` before `insertHistoryEvents`, after the column
  UPDATE). Replay-safe because the executor **ignores** `WorkflowExecutionFinished`
  (`executor.go` — no handler), so only reader paths (`GetWorkflowResult`, diag) consume it, and
  they go through the injecting read path. Proven: result divergence (column=99 vs blob=42 →
  `GetWorkflowResult` returns 99), result/error blob-stripped tests, failed-workflow error
  round-trip (via `workflowerrors.Error` JSON), and sub-workflow result still reaches the parent.
- **`SubWorkflowCompleted`/`SubWorkflowFailed` are intentionally OUT OF SCOPE.** Those are
  inter-workflow *delivery messages* to the parent (read by the parent's replay via
  `handleSubWorkflowCompleted`), not duplicates of the child's terminal event. De-duplicating
  them would cross instance boundaries and touch determinism-critical parent replay — not worth
  the risk. The child's result bytes live in the child's `instances.result` column AND in the
  parent-bound message; that is correct, not redundant.
- **History is no longer self-contained for inputs or terminal result/error.** A start or
  finished event loaded *without* going through `GetWorkflowInstanceHistory`/`GetWorkflowTask`
  (a future direct reader, external tooling, or an upstream merge that bypasses the injection)
  will see empty inputs/result/error. The `instances` columns are now authoritative; any new
  reader of those two events must source from the columns.
- **Partial irreversibility.** Rows written after this change cannot recover inputs/result/error
  from the blob (empty there) — only from the columns. The divergence tests establish the columns
  are authoritative, so this is acceptable, but there is no blob fallback for new rows.

## ContinueAsNew: history scoping, cleaning, and lineage (findings)

How it works today (verified):
- Each ContinueAsNew creates a **new execution row** (same `instance_id`, new
  `execution_id`, fresh history). The old execution gets `state=ContinuedAsNew` and
  `completed_at=now`.
- `GetWorkflowInstanceHistory` is scoped to **one `(instance_id, execution_id)`** — it
  does NOT merge history across continuations. There is no "full lineage history" call.
- **Forward link only:** the OLD execution's `WorkflowExecutionContinuedAsNew` event
  carries `ContinuedExecutionID` → the next execution. The NEW execution's
  `WorkflowExecutionStarted` has **no backward pointer** to its predecessor.
- **Promotion (Phase 1):** `input` + `workflow_name` are populated per execution (each
  continued execution gets its own input). `result`/`error` are only on the execution
  that truly `Finished` — ContinuedAsNew executions have `result=null` (they handed off,
  didn't return). This is correct: a continued execution produced no final result.

With vs. without cleaning (`WithRemoveContinuedAsNewInstances`):
- **Without (default):** all execution rows + histories retained. Lineage is walkable
  **forward** via `ContinuedExecutionID` (start at the head, follow to the finished
  one). diag list shows N rows per continued instance. Storage grows per continuation
  (until normal retention sweeps by `completed_at`).
- **With cleaning:** the previous execution (row + history + attributes) is DELETED on
  each continuation. Only the current/terminal execution survives (keeps its own input,
  and result if finished). **Lineage is unrecoverable** — the forward links lived in the
  now-deleted old executions, and the survivor has no backward pointer. Proper for
  **scheduler/cron-style** workflows (only "now" matters); NOT for cases needing an
  audit trail.

## Candidate feature: durable backward lineage pointer

**Problem:** continuation lineage is forward-only and stored in the ephemeral old
executions, so cleaning destroys it and the surviving row can't tell you what it
continued from.

**Proposal:** record a durable **backward** reference on each continued execution:
- Add `previous_execution_id varchar NULL` (and/or `original_execution_id`) — set when
  `createInstance` creates a continued execution (the ContinueAsNew path knows the old
  execution id). Also carry it on `ExecutionStartedAttributes` so it's in history too.
- Then, even **with cleaning**, the current row knows its predecessor (or the original
  head), so lineage/"this is run #k of instance W1" is answerable from the `instances`
  row alone — no forward-walk, no dependence on retained old executions.

**Pairs with:**
- The input/result promotion (another promoted column on `instances`).
- The diag rewrite (render the continuation chain; show "run N of M").
- Per-state retention (decide lineage retention independently).

**Note:** small, additive (nullable column + one write-path assignment on the
ContinueAsNew create path + optionally the start attributes). Low risk; a new
append-only migration.

## Pre-release: rename the module path (deferred)

The module is still `github.com/denisaditya0/go-workflows` (kept for drop-in compatibility
during development). Before tagging a release, rename it to the fork's own path
(`github.com/denisaditya0/go-workflows`) so it can be consumed by `go get <fork-url>`
without a `replace` directive and so the module owns its identity/provenance.

**Why defer until after LISTEN/NOTIFY:** the rename rewrites imports across ~150 files;
doing it while feature branches are in flight would force every branch to rebase across
the rename. Do it as the *last* step before the release tag.

**Mechanics when we do it:**
- Change the `module` line in `go.mod`.
- Scripted rewrite of every `github.com/denisaditya0/go-workflows/v2/...` import across the repo.
- Update the companion app (`apimicro-testing-worker`) imports.
- Verify: `go build ./...`, `go vet ./...`, full `backend/postgres` suite.

**Tradeoff being accepted:** renaming breaks the drop-in property (consumers importing the
old path must update), which is fine for an independently published, tagged module.

## Workflow chaining: in-process hook, not a durable dispatcher

**Decision:** chaining is a `middleware.Hook` that reacts to a workflow's terminal event
and starts the target. It is in-process and best-effort. There is no chain table, no
cursor, no lease, and no polling loop.

**Why:** the durable dispatcher added in `v1.11.0` (migration `000007`,
`engine.ChainStore`, a per-chain cursor and claimed runs) buys at-least-once hand-off
across a crash, at the cost of a schema, a second background runtime, and multiple moving
parts. In practice that window — between the source committing and the hook creating the
target — is tiny, and the hook already runs after the commit in the completing worker.
For callers that genuinely need guaranteed, owned succession, a **subworkflow** is the
right tool and is already fully durable. Two chaining designs would also be one too many.

**Semantics we keep:**
- Exactly-once per appended terminal event from the completing worker's perspective; the
  hook is never called during replay, so determinism is unaffected.
- Deterministic target IDs (`chainID` + hash of the source instance ID) keep retries
  idempotent via `engine.ErrInstanceAlreadyExists`.
- Exponential retry (2s doubling, cap 5m) for transient create errors.

**Semantics we gain:** a `TriggerCanceled` trigger. The history event carries the canceled
outcome directly, so cancellation no longer has to be inferred from the `instances` row
(which the DB-polling design could not distinguish from completion).

**Semantics we give up:** at-most-once across a hard crash in the commit-to-create window.
This is documented in `docs/chains.md`, and the recommendation is always "use a subworkflow
when ownership or durability matters."

**Migration:** `v1.12.0` removes `backend/chains.go`, `backend/postgres/chains.go`, and the
`000007_workflow_chains` migration. Development/test databases are recreated on start; an
existing database that already applied `000007` must be dropped or manually rolled back.

## Poisoned workflows: fail fast, quarantine opt-in

**Decision:** the engine already fails a workflow for deterministic failures — workflow
and activity panics are recovered and fail the instance, `MaxHistorySize` overruns fail it,
and replay/non-determinism errors fail it (`workflowCompleted(nil, err)`). Those never
loop. What can loop is a task that fails *before* producing a result (executor
construction, metadata/propagator errors, `catchupOnHistory` mismatches): the task is not
completed, its lock expires, and it is retried forever.

**Mechanism:** backends may implement `engine.WorkflowTaskFailureRecorder` (an optional
capability, not part of `Backend`, so implementations and mocks keep compiling). On the
execute-error path the worker increments `instances.task_failure_count` and, at
`MaxWorkflowTaskAttempts`, completes the instance as failed with the last error through
the normal completion path (so history and the promoted `error` column stay correct).
The counter resets to 0 on every non-quarantine completion and is kept on quarantine,
and the worker sets `task.Quarantined` so completion persists `instances.quarantined`.
That marker distinguishes a dead-lettered instance from an ordinary failure and is
queryable via `diag.InstanceFilter.QuarantinedOnly` (`?state=quarantined` in the diag UI).
Cancellations (`context.Canceled`/`DeadlineExceeded`) never count.

**Hard-crash loops.** A task that kills the worker process never returns an error, so
graceful-error counting can't see it. `GetWorkflowTask` therefore also counts
`instances.task_rescue_count` when it claims a task whose lease had already expired (the
previous claim never completed). Once that reaches `MaxWorkflowTaskAttempts` the task is
handed back already flagged `Quarantined`, and the worker fails it without executing the
workflow code — breaking the crash loop. Both counters reset on completion and feed the
same quarantine transition. Counting only happens when `MaxWorkflowTaskAttempts > 0`.

**Default:** `MaxWorkflowTaskAttempts` defaults to **10** (since v1.17.3, see
`docs/release-notes/v1.17.3.md`), so quarantine counting is on by default. Set it to
0 to disable counting and keep the fail-and-retry-forever behavior; tuning it is a
deliberate dead-letter policy, River-style but per instance.

**Terminate and retention.** `TerminateWorkflowInstance` (client method + the optional
`engine.WorkflowTerminator` capability on the Postgres backend) force-stops an active
instance without running workflow code: it appends a `WorkflowExecutionTerminated` history
event, discards queued work, and marks the instance finished — the same terminal state
quarantine writes, as a manual trigger. `WithRetentionPeriod` enables a `RetentionWorker`
that periodically calls `RemoveWorkflowInstances(RemoveFinishedBefore(now-period))` to bound
growth; there is no leader election and the deletes are idempotent, so concurrent cleaners
are harmless.

**Notifications.** Task-ready notifications (`engine.WithTaskNotifications`) use a
trigger-fired `pg_notify` channel and an opt-in LISTEN connection; polling stays the
default and fallback, and idle poll backoff turns on automatically when notifications are
active. The trigger fires only when the inserted row is claimable immediately
(`visible_at` null or past); a timer or retry scheduled for later would otherwise wake a
poller that finds nothing, and nothing would signal when it becomes due. Workers close
that gap by returning the next due time with the claim
(`engine.TaskClaim.NextDue`, computed on the empty claim path) and sleeping
exactly until then, so the idle backoff no longer delays timers, retry sleeps or
reclaimed leases; a rate-limited queue waits for its next token instead of the backoff.
The wake-up decision itself lives in one place (`internal/workerengine/wakeup.go`,
see `docs/design-wakeup.md`).
The listener exposes `notify.listener.connected` (gauge) and
`notify.listener.reconnects` (counter) so missed-wakeup windows are visible. Flipping
notifications on by default is deferred to a major release, once that telemetry shows the
connection/write profile is safe.
