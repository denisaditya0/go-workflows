# go-workflows v3 Release Details — v3.0.0 / v3.1.0 / v3.2.0

Status: **proposal for discussion** (no code written).
Written: 2027-01-03. Companion to `docs/design-v3.md` (storage/port) and
`docs/design-v3-features.md` (feature architecture + cross-framework survey).

Each release below lists: scope, per-feature detail (API, storage, behavior,
tests), breaking changes, non-goals, and an acceptance checklist.

---

# v3.0.0 — "Complete the Model" (breaking)

Theme: the storage/port rewrite plus the primitives that make go-workflows a
complete durable-execution model (queries, updates, patching, saga, priority).

Module path: `github.com/denisaditya0/go-workflows/v3`.

## A. Breaking baseline (prerequisites)

| # | Change | Where |
|---|---|---|
| A1 | Module path → `/v3`; all imports updated | everywhere |
| A2 | `RawEvent` port: backend speaks raw event bodies; typed decode moves above the port | `engine`, `postgres`, `client`, `worker` |
| A3 | `events` table replaces `pending_events` + `history` + `attributes`; `uuid` columns for `event_id`/`execution_id`/`activity_id` | `postgres`, migration |
| A4 | One claim path per task kind (`ClaimWorkflowTasks` / `ClaimActivityTasks`); delete `engine/batch.go`, `*BatchGetter`, single-`Get*` duplicates | `engine`, `postgres`, `internal/workerengine`, `engine/mock` |
| A5 | `WorkerName` becomes a label; per-claim `lease_token` + `attempt` gates ownership; DB-time leases; `Release*Task` on drain | `engine`, `postgres`, `worker` |
| A6 | Constructors return errors: `postgres.New`, `postgres.NewWithDB`, `worker.New`, `worker.NewWorkflowWorker`, `worker.NewActivityWorker` return `(T, error)`; no panics | `postgres`, `worker` |
| A7 | Options become value types with `DefaultOptions.With(...)`; passing `nil` options uses defaults without mutating the global | `worker`, `engine` |
| A8 | `GetWorkflowResult` follows `ContinueAsNew` chains | `client` |
| A9 | Payload offload: `engine/blob` + `offload` decorator + `blobstore/{memory,fs,postgres,s3}` | new packages |
| A10 | Legacy v2 reader for cutover (`postgres/legacy_read.go`) — temporary, deleted after retention drains | `postgres` |

Details of A2–A5, A9, A10 are in `docs/design-v3.md`.

## B. Message passing (queries, updates, signal dedupe)

### B1. Queries
- **API**
  ```go
  // workflow side (must be registered on every execution path)
  workflow.SetQueryHandler(ctx, "progress", func(ctx workflow.Context) (Progress, error) { ... })

  // client side
  q, err := c.QueryWorkflow(ctx, instance, "progress")            // any JSON-able result
  var p Progress
  p, err = client.QueryWorkflowTyped[Progress](ctx, instance, "progress", args...)
  ```
- **Storage**: `queries` table — `id uuid`, `instance_id`, `execution_id`, `name`, `input bytea`, `state` (pending/running/done/error/expired), `result bytea`, `error text`, `created_at`, `expires_at`. Partial index on `state='pending'`.
- **Behavior**: query is NOT a history event; wakes the worker via the task-ready channel; worker replays head state (or uses the pinned executor cache), runs the handler read-only, writes the result. Query timeout (default 10s, option `QueryTimeout`). Query on a finished instance allowed while the row exists. A command issued inside a query handler is a runtime error (fails the query, no history write).
- **Tests**: query mid-run, query after finish, query timeout, query with args, query handler issuing activity → error, no history appended (assert event count unchanged), tester helper.
- **Risks**: replay cost on long histories — mitigated by pinned executor; snapshot query state deferred to v3.1.

### B2. Updates
- **API**
  ```go
  workflow.SetUpdateHandler(ctx, "add-item", func(ctx workflow.Context, it Item) (Cart, error) { ... })
  workflow.SetUpdateValidator(ctx, "add-item", func(ctx workflow.Context, it Item) error { ... })

  cart, err := client.UpdateWorkflowTyped[Cart](ctx, instance, "add-item", item, client.WithUpdateRequestID("req-1"))
  ```
- **Storage**: events `UpdateRequested` (carries `request_id`), `UpdateAccepted`/`UpdateRejected`, `UpdateCompleted` (carries result/error). Dedupe index on `(instance_id, execution_id, request_id)`.
- **Behavior**: client writes `UpdateRequested` as a pending event and waits; worker runs validator (no history event on rejection — returns validation error), then handler; completion recorded; client receives result via notification/poll with timeout. Update handlers are serialized per execution. A duplicate `request_id` returns the stored result (idempotent).
- **Tests**: success, validation rejection, handler error, timeout, duplicate request_id idempotency, concurrent updates serialize, tester helper.

### B3. Signal dedupe
- `SignalOptions{ID string}` on `client.SignalWorkflow` / `SignalWithStart`; dedupe on `(instance, signal_id)` via a partial unique index on `events`. Empty ID = no dedupe (current behavior).
- **Tests**: same ID twice → second is a no-op; different IDs both delivered.

## C. Versioning: `workflow.GetVersion`

- **API**:
  ```go
  const (
      workflow.DefaultVersion = -1
      workflow.MinSupportedVersion = -1  // optional alias
  )
  v := workflow.GetVersion(ctx, "add-third-step", workflow.DefaultVersion, 2)
  if v >= 2 { /* new path */ }
  ```
- **Storage**: new history event `PatchMarker{ChangeID string, Version int}` (no payload; fits in header).
- **Behavior**: first non-replay encounter appends the marker and returns `max`; replay returns the recorded version; missing marker returns `min`. Unknown/duplicate change IDs → deterministic error.
- **Tests**: fresh run takes new path; replay takes recorded path; two versions of same change ID; marker replay across ContinueAsNew (marker does not carry over — documented); analyzer rule for literal change IDs.

## D. Orchestration helpers

### D1. `workflow.Map` / `workflow.Parallel`
```go
results, err := workflow.Map(ctx, items, fn,
    workflow.WithParallelism(8),
    workflow.WithFailFast(false),
)
```
- `fn func(workflow.Context, T) (R, error)`; runs via workflow goroutines/futures, bounded by a deterministic semaphore channel; results in input order; errors aggregated with `errors.Join` (when not fail-fast, all scheduled work completes).
- `workflow.Parallel(ctx, f1, f2, ...)` for heterogenous fan-out.
- **Tests**: order, error aggregation, fail-fast, parallelism bound (activity call concurrency observed), empty input, cancellation.

### D2. `workflow.NewSaga`
```go
saga := workflow.NewSaga(ctx)
saga.AddCompensation(ReleaseInventory, orderID) // before forward call
// ... forward activity ...
if err != nil { _ = saga.Compensate(workflow.NewDisconnectedContext(ctx)) }
```
- LIFO compensations in a disconnected context; each compensation is an activity call with `DefaultActivityOptions` overridable via `WithCompensationOptions`.
- `Compensate` returns a `*CompensationError{Completed []string, Failed []CompensationFailure}` when partial.
- **Tests**: full unwind order, partial failure surfaced, compensation timeout/retry, no compensations registered.

### D3. `SubWorkflowOptions.ParentClosePolicy`
- `ParentClosePolicyCancel` (default, current behavior) / `ParentClosePolicyTerminate` / `ParentClosePolicyAbandon`.
- Storage: `parent_close_policy` on the sub-workflow start event; parent completion applies the policy to active children.
- **Tests**: cancel / terminate / abandon on parent end.

## E. Reliability

### E1. Workflow ID reuse policy
- **API**: `client.WorkflowInstanceOptions{InstanceID, ReusePolicy}`:
  - `ReusePolicyAllowDuplicate` (default) — create unless an **active** execution exists (current behavior).
  - `ReusePolicyRejectDuplicate` — error if any execution exists.
  - `ReusePolicyAllowDuplicateFailedOnly` — create only if last execution is failed/canceled/terminated.
  - `ReusePolicyTerminateIfRunning` — terminate active then create.
- **Storage**: none (reads existing rows + the unique active index).
- **Tests**: each policy against active / finished / failed instances; concurrent creates atomic.

### E2. Dead-letter requeue
- **API**: `client.RequeueQuarantined(ctx, instance)` (and dashboard action).
- **Behavior**: reset `quarantined=false`, `task_failure_count=0`, `task_rescue_count=0`, state `Active`, clear error/result promotion, enqueue task. Only valid on quarantined instances; returns `ErrInstanceNotFound`/state errors otherwise.
- **Tests**: requeue → task claimed; non-quarantined → error; counters reset.

### E3. (v3.0) Signal caps count logical bytes
- With payload offload, pending-signal byte accounting uses `raw_size` from envelopes.

## F. Flow control

### F1. Priority
- **API**: `ActivityOptions.Priority int`, `WorkflowInstanceOptions.Priority int` (default 0).
- **Storage**: `activities.priority`, `instances.priority`; claim `ORDER BY priority DESC, id ASC`.
- **Tests**: higher priority claimed first within a queue; same priority FIFO; dashboard shows priority.
- **Note**: no aging in v3.0; document starvation risk.

### F2. Concurrency keys
- **API**: `ActivityOptions.ConcurrencyKey string`; `worker.Options.ConcurrencyLimits map[string]int` (or `engine.BackendOptions.ConcurrencyLimits`).
- **Storage**: `activities.concurrency_key text`; partial index `(concurrency_key) WHERE locked_until IS NOT NULL`.
- **Behavior**: claim skips rows whose key currently has `>= limit` locked rows (count inside the claim transaction). Cross-worker correct because count + claim share the transaction. Key with no configured limit = unlimited.
- **Tests**: limit respected under parallel workers; different keys independent; limit 0/unset semantics; claim + release frees a slot.

## G. Scheduling

### G1. `MaxCatchupRuns`
- `ScheduleSpec.MaxCatchupRuns int` (0 = unlimited, negative = validation error; contradictory with `CatchupNone` rejected). Stateless: count missed occurrences from `NextRunAt`+trigger+now; over cap → fast-forward `NextRunAt` past now. Migration `000021` (carried from v2.4 plan; renumber for v3 if the bridge shipped).

### G2. Overlap policies
- `ScheduleOverlapPolicy`: `Skip` (default), `Allow`, `BufferOne`, `CancelOther`. `BufferOne` = run one queued fire after the active one; `CancelOther` = cancel the active instance before starting.

### G3. Fencing + DB time for schedules
- Schedule claim uses a `lease_token` and `clock_timestamp()`; advance is a CAS on `next_run_at`.

## H. State, visibility, operations

### H1. Search attributes & memo
- **API**: `WorkflowInstanceOptions.SearchAttributes map[string]any` (indexed, jsonb GIN — today's `Metadata`) and `Memo map[string]string` (opaque, new `instances.memo` column).
- `engine.InstanceFilter.Search` matches search attributes; dashboard list filters by them.
- **Tests**: filter by attribute; memo not filterable; type round-trip.

### H2. OpenTelemetry middleware
- New package `middleware/otel`: W3C traceparent propagation via `ContextPropagator`; spans for workflow task, activity task, client calls; attributes `workflow.name`, `workflow.instance_id`, `activity.name`, `activity.attempt`.
- No dependency in the root module: `middleware/otel` is a separate module/`go.mod` or built with build tags? **Decision:** separate Go module under `middleware/otel` (so consumers who don't use OTel don't pull it).

### H3. Lineage
- `client.GetExecutionLineage(ctx, instanceID) ([]ExecutionRef, error)`; API `GET /api/instances/{instanceID}/executions`; dashboard prev/next links + timeline; `GetWorkflowResult` chain following (A8).

### H4. Dashboard/diag updates
- Search-attribute filter UI, priority display, requeue-quarantined action, blob-ref badge (resolved via backend), lineage.
- Existing security model unchanged (same-origin, JSON content-type, body limits, auth warning).

## I. Analyzer updates (v3.0)
- Query/update handlers must not issue commands (`ExecuteActivity`, timers, sub-workflows, signals).
- `GetVersion` change IDs must be string literals.
- `Saga.AddCompensation` before the corresponding forward activity (warning).
- No raw `select` in workflows (existing) must cover the new helpers.

## J. Migration & docs (v3.0)
- `docs/migration-v2-v3.md`: breaking change list + code transforms.
- Dual-reader cutover runbook; envelope writes off by default until readers are deployed.
- Docs site regenerated with new feature pages (queries, updates, patching, saga, map, priority, concurrency keys, search attributes, OTel, lineage).

## K. Acceptance checklist (v3.0.0)
- [ ] All v2 tests ported to v3 pass (with `RawEvent` port).
- [ ] `go test ./...` green with `-race`; Postgres e2e suite green.
- [ ] No panics in constructors; `go vet`/lint clean.
- [ ] `offload` + `blobstore/postgres` e2e (big payload in/out, replay determinism, GC).
- [ ] Query/update/patch/saga/map/reuse/requeue/priority/concurrency-key/schedule-cap tests.
- [ ] `tester` supports queries and updates; mock clock unchanged.
- [ ] Dual reader: v2 execution finishes under v3; new execution on `events`; drop-legacy migration tested.
- [ ] Analyzer catches the new rules.
- [ ] Docs + migration guide published; docs site builds strict.

## L. v3.0.0 non-goals (deferred)
Event triggers, awakeables/promises, worker slots, per-key rate limits/fairness,
debounce/batch/singleton, activity cancellation, workflow timeouts, DAG helper,
durable chain outbox, payload encryption, upsert search attributes, pause/resume,
SSE, CLI, backfill, multi-tenancy, rerun.

---

# v3.1.0 — "The Ecosystem" (additive)

Theme: the features that make it feel like a complete platform, all additive
(new columns/tables + new APIs). No breaking changes; migration `000022+`.

## 1. Event-driven triggers
- **API**
  ```go
  c := client.New(b)
  err := c.Triggers().Create(ctx, engine.TriggerSpec{
      ID:       "order-created",
      Event:    "order.created",
      Workflow: OrderWorkflow,
      Queue:    "orders",
      Flow: engine.TriggerFlow{
          Debounce:    5 * time.Second,
          Concurrency: 10,
          RateLimit:   &engine.RateLimit{PerSecond: 5, Burst: 10},
          Singleton:   true,
      },
  })
  err = c.PublishEvent(ctx, "order.created", payload)
  ```
- **Storage**: `triggers`, `trigger_events` (id, event, payload, state, created_at, processed_at). Worker drains with lease token.
- **Behavior**: PublishEvent inserts; drainer applies debounce (one run per quiet window, latest event), batch (N events → one run with `[]Event`), singleton (one active per key), throttle/rate limit; creates instances with deterministic IDs (`trigger:<id>:<dedupe-key>`).
- **Tests**: debounce, batch, singleton, rate limit, multi-worker drainer race, deterministic IDs.

## 2. Awakeables & durable promises
- **Awakeables**:
  ```go
  fut, token := workflow.NewAwakeable[Approval](ctx, "approval")
  // token is handed to an external system; workflow awaits fut
  approve, err := client.ResolveAwakeable(ctx, token, Approval{...})
  // or client.RejectAwakeable(ctx, token, reason)
  ```
  Storage: `awakeables(id uuid PK, instance, execution, name, state, value, error, expires_at)`; resolving inserts a pending event (signal-like) into the workflow. Expiry optional.
- **Durable promises**: `workflow.NewPromise[T](ctx, name)` — resolved once per execution, retrievable multiple times; stored as `promises(instance, execution, name, value)`; resolved via signal/update or `client.ResolvePromise`. Used for coordination between handlers of the same workflow (Restate-style).
- **Tests**: resolve-before-wait, reject, multiple waiters, expiry, cross-worker resolution.

## 3. Worker slots & slot cost
- `worker.Options.Slots int` (default = max parallel tasks); `ActivityOptions.SlotCost int` (default 1). Claim loop tracks slot usage; a task only starts when free slots ≥ cost.
- Storage: optional `activities.slot_cost` if backend-enforced; otherwise worker-local (documented).

## 4. Per-key rate limits & fair scheduling
- `ActivityOptions.ConcurrencyKey` reuses the key for rate limiting: `worker.Options.KeyRateLimits map[string]RateLimit` or per-key limits table. Claim applies token bucket per key (same claim-time gate as queue limits).
- Fair scheduling: claim order rotates by key (round robin) using `last_claimed_at` per key.

## 5. Activity cancellation via heartbeat
- `activities.cancel_requested boolean default false`. Workflow cancellation of a running activity (via context) sets the flag.
- `activity.Heartbeat` returns `activity.ErrCanceled` when set; worker cancels the activity context (poll on heartbeat wake). Add `activity.Canceled(ctx) bool`.
- **Tests**: cancel workflow → activity heartbeat returns ErrCanceled; activity ignores cancel → completes; no double result.

## 6. Workflow / run timeouts
- `WorkflowInstanceOptions.ExecutionTimeout`, `RunTimeout`; stored on `instances` (`execution_timeout_ns`, `run_timeout_ns`); a timeout event with `visible_at` at start; when due, workflow task raises timeout error / cancels context.
- **Tests**: timeout fires, replay deterministic, ContinueAsNew resets run timeout.

## 7. DAG helper (`workflow/dag`)
- `dag.Define(nodes...)`, dependency edges, parent output → child input mapping, or-groups, per-node retry/timeout; cycle detection at definition.
- Built on `workflow.Map` + futures + select; no new engine machinery.
- **Tests**: order, parallelism, or-group, cycle error, failure propagation.

## 8. Durable chain outbox
- `pending_handoffs` table written in the `CompleteWorkflowTask` transaction; worker drains it (lease token). Replaces in-process `middleware/chain` hook queue while keeping the same `chain.NewRules`/`NewHook` API (hook becomes an optional in-process accelerator; outbox is source of truth).
- **Tests**: crash between commit and handoff → still fires after restart; retries; deterministic target IDs.

## 9. Payload encryption
- `converter.Encoder` decorator or `engine.WithPayloadEncryptor(Encryptor)`; `Encryptor` has `Encrypt(plaintext []byte) (ciphertext []byte, keyID string, err error)` and `Decrypt`. Envelope unchanged; body encrypted before blobs/DB. Key rotation via keyID in envelope metadata.

## 10. Upsert search attributes from workflow
- `workflow.UpsertSearchAttribute(ctx, key, value)` → history event + projection to `instances.metadata`.
- **Tests**: upsert visible in list filter; replay-safe (event-driven).

## 11. Pause / resume instance
- `client.PauseWorkflowInstance(ctx, instance)` / `ResumeWorkflowInstance`; `instances.paused bool`; claim skips paused; cancel/terminate unaffected; dashboard action.
- **Tests**: paused instance not claimed; resume continues; signals still accepted while paused.

## 12. Live event stream (SSE)
- `GET /api/instances/{instanceID}/{executionID}/events/stream` (SSE) — tails history (`after_seq`), uses LISTEN/NOTIFY or short polling. Dashboard live history view.

## 13. `workflowctl` CLI
- Commands: `list`, `get`, `signal`, `query`, `update`, `cancel`, `terminate`, `requeue`, `schedule {list,create,pause,resume,trigger,delete}`, `queue {pause,resume,rate-limit}`, `stats`. Connects via backend DSN (uses `client` + `postgres` adapter) or dashboard URL.

## 14. Scheduler backfill
- `sched.Backfill(ctx, scheduleID, from, to)` — creates instances for the requested window (respecting overlap/catch-up cap), returns list of instance IDs.

## 15. v3.1 acceptance checklist
- [ ] All new features additive: old v3.0 binaries/configs keep working; new columns nullable.
- [ ] e2e for triggers, awakeables, slots, key rate limits, cancel-via-heartbeat, timeouts, DAG, outbox, encryption, upsert SA, pause/resume, SSE, CLI, backfill.
- [ ] Analyzer + tester updated for new primitives.
- [ ] Docs pages per feature.

---

# v3.2.0 — "Scale & Tenancy" (additive)

Theme: multi-tenant and large-scale operations. Additive; migration `0000xx+`.

## 1. Multi-tenancy / namespaces
- **API**: `client.WithNamespace("acme")`, `worker.Options.Namespace`, `postgres.WithNamespace`; new `tenants` table with quotas.
- **Storage**: `namespace text NOT NULL DEFAULT 'default'` on `instances`, `activities`, `events`, `schedules`, `triggers`; unique indexes become `(namespace, instance_id, …)`; queues can be namespace-scoped.
- **Behavior**: all list/stats/schedule/trigger queries scope by namespace; per-tenant quotas (`max_active_instances`, `max_events_per_day`) enforced at create/claim.
- **Tests**: cross-namespace isolation (no accidental claim/visibility), quotas, default namespace backward compatibility.

## 2. Rerun / restart from failure
- **API**: `client.RerunWorkflowInstance(ctx, instance, RerunOptions{FromSeqID, ResetToState})` (Conductor/DBOS style).
- **Behavior**: creates a new execution linked via `parent_rerun_of` (or `previous_execution_id`); optional replay of history up to a chosen event and re-execution from there; or full restart with same input.
- **Storage**: `rerun_of` column on `instances`; copies/links history prefix (blob refs reused, not duplicated).
- **Tests**: rerun from failed step, rerun from start, lineage visible, no double side-effect on completed steps (history up to point is reused).

## 3. Worker labels / affinity
- `worker.Options.Labels map[string]string`; `ActivityOptions.RequireLabels map[string]string` / `WorkerSelector`; claim filters by labels stored on `activities`/`instances` at schedule time; labels registered on a `workers` table or derived from worker registration heartbeat.
- **Tests**: task routed only to matching worker; unmatched task waits; label updates.

## 4. Per-tenant quotas & rate limits
- Extends §1: per-namespace rate limits and concurrency limits; dashboard tenant view.

## 5. Advanced visibility
- Projection table `instance_visibility` for search attributes (indexed), custom list filters, cursor pagination kept; optional retention of visibility after instance removal.
- Query language decision: document a simple filter syntax (e.g. `attr=value`), not SQL passthrough.

## 6. v3.2 acceptance checklist
- [ ] Namespace isolation tests (instances, activities, events, schedules, triggers, visibility, stats).
- [ ] Quota enforcement tests.
- [ ] Rerun semantics + lineage tests.
- [ ] Worker label routing tests.
- [ ] Migration from default namespace: existing rows get `'default'`; nothing breaks.

---

# v3.3.0 — Agentic Layer (candidate, optional)

An optional `agent` module built only on v3 primitives: session-per-workflow,
tool registry (tools = activities/sub-workflows), budgets (steps/tokens/cost via
workflow counters + v3.1 flow control), approvals (updates/awakeables), memory
(blob offload + search attributes), streaming (SSE/heartbeats), multi-agent
(sub-workflows + Map/DAG), reactive sessions (SignalWithStart / event triggers).
No LLM/MCP/provider SDKs in the root module. Full proposal in
`docs/design-agentic.md`.

---

# Cross-release ordering & dependencies

```
v3.0.0  storage/port + queries/updates/patching/saga/map/reuse/requeue/priority/concurrency-keys/SA/OTel/lineage
   │
   ├─ v3.1.0  triggers/awakeables/promises/slots/key-rate/cancel-heartbeat/timeouts/DAG/outbox/encryption/upsert/PA/SSE/CLI/backfill
   │
   └─ v3.2.0  namespaces/rerun/labels/quota/visibility
```

- v3.1 depends on v3.0's `events` table, lease tokens, blob offload, and query/update plumbing.
- v3.2 depends on v3.1's trigger/rate-limit infrastructure and v3.0's schema.
- No release should ship with a schema change that is not additive on top of the
  previous minor (migrations numbered sequentially).
