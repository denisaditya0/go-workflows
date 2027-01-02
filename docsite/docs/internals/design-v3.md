# go-workflows v3.0.0 — Design Proposal

Status: **proposal for discussion** (no code written).
Written: 2027-01-03. Baseline: v2.2.0 (v2.3.0 / v2.4.0 are the bridge releases; see
`docs/handoff-roadmap.md`).

---

## 1. Why v3

v2 is correct and tested, but it has grown through incremental additions:
six tables, ~15 optional backend capabilities, three overlapping task-claim paths,
and payloads stored inline in `attributes`. For large inputs (RAG documents, batch
datasets) every event costs two rows plus its payload, and replay re-reads and
re-deserializes all of it.

v3 is a **breaking reset** that keeps the good parts (plain-Go authoring, the
deterministic replay model, the Postgres-only focus, the package-role split) and
redesigns the storage contract and the engine boundary around three ideas:

1. **The backend port speaks raw event bodies, not typed attributes.**
   Encoding, compression, and payload offloading become a *storage* concern, not a
   *domain* concern.
2. **Large payloads live in a `BlobStore`, referenced by a content-addressed
   envelope.** Postgres stays fast with small rows; the same mechanism works with
   an in-Postgres blob table or an external object store.
3. **Fencing and leases are first-class.** Per-claim lease tokens and database-time
   lease math replace the `worker`-string ownership check.

Non-goals for v3:
- Changing the workflow authoring API (`workflow.*`, `activity.*`) — it stays the
  same apart from ContinueAsNew ergonomics (still manual, §11).
- Adding another database backend. Postgres-only stays.
- Automatic ContinueAsNew / implicit history compaction (still explicit).

---

## 2. Breaking changes at a glance

| Area | v2 | v3 |
|---|---|---|
| Module path | `.../go-workflows/v2` | `.../go-workflows/v3` |
| Backend port | typed `[]*history.Event` / `Attributes` | `RawEvent` bytes + typed decode above the port |
| Payload storage | inline in `attributes` table | envelope + `BlobStore` (content-addressed) |
| Events table | `pending_events` + `history` + `attributes` | one `events` table + `blob_refs` envelope |
| Task claim | 3 overlapping paths (`Claim*`, `BatchGetter`, `Get*`) | one claim path, one optional batch interface |
| Ownership | `worker` string match | per-claim `lease_token` UUID match |
| Lease clock | Go `time.Now()` from workers | database `clock_timestamp()` |
| Constructors | `New(...)` panics on error | `New(...) (T, error)`; no panics |
| Scheduler | in-process claims, unbounded catch-up | fenced claims, bounded catch-up, overlap policies |
| History chain | `previous_execution_id` only | lineage query + dashboard chain view |

---

## 3. Package architecture (v3)

The v2 role model (`docs/flow.md`) is kept, with the redundant layers removed.

```
row 6  apps / samples                    samples/*, bench
row 5  extensions & presentation         middleware/chain, diag, dashboard
row 4  planes                            client, worker
row 3  seam                              middleware (Middleware, Hooks)
row 2  execution engines                 internal/{workerengine,activityengine,workflowengine,schedulerengine}
                                         workflow/executor (public contract)
row 1  ports & adapters                  engine (port + nouns)
                                         engine/blob (BlobStore port)
                                         postgres (adapter, implements engine + blob in-db)
                                         blobstore/{s3,fs,memory} (optional BlobStore adapters)
                                         offload (Backend decorator + envelope codec)
row 0  nouns and DSL                     engine/core, workflow, activity
```

Changes:
- **`engine/payload` + `engine/converter`** stay (codecs), but the converter no
  longer sees envelopes — the port does.
- **`engine/batch.go` is deleted** (see §5).
- **`engine/history`** keeps the typed event structs but `SerializeAttributes` /
  `DeserializeAttributes` move behind the port boundary; history records gain a
  stored-form envelope (`__blob_ref` or inline).
- New top-level package **`offload`** = `Blobber` backend decorator + envelope
  codec + key scoping + cache. It is optional: a plain Postgres backend without a
  `BlobStore` works exactly as v2's did (inline payloads).
- New package **`engine/blob`** = `Store` interface, `Ref`, `Digest`, `ErrNotFound`.

---

## 4. The v3 backend port

### 4.1 Raw events at the boundary

```go
// engine/raw.go

type RawEvent struct {
    ID             string
    SeqID          int64
    ScheduleEventID int64
    Type           history.EventType
    Timestamp      time.Time
    VisibleAt      *time.Time

    // Small, queryable header fields stay inline (queue, workflow name, activity
    // id, signal name). The header is what claim queries and diagnostics read.
    Header Header

    // Full serialized attributes. This is the only offloadable field.
    Body []byte
}
```

The port exchanges `RawEvent` slices:

```go
type Backend interface {
    // instance lifecycle
    CreateWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event RawEvent) (created bool, err error)
    CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event RawEvent) error
    RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error
    RemoveWorkflowInstances(ctx context.Context, opts ...RemovalOption) error
    GetWorkflowInstanceState(ctx context.Context, instance *core.WorkflowInstance) (core.WorkflowInstanceState, error)

    // history / reads
    GetWorkflowInstanceHistory(ctx context.Context, instance *core.WorkflowInstance, after *int64) ([]RawEvent, error)
    GetWorkflowInstanceHistoryPage(ctx context.Context, instance *core.WorkflowInstance, after *int64, limit int) ([]RawEvent, bool, error)

    // signals
    SignalWorkflow(ctx context.Context, instanceID string, event RawEvent) error

    // workflow tasks
    ClaimWorkflowTasks(ctx context.Context, queues []core.Queue, worker string, lease Lease) ([]*WorkflowTask, error)
    ExtendWorkflowTask(ctx context.Context, task *WorkflowTask, lease Lease) error
    CompleteWorkflowTask(ctx context.Context, task *WorkflowTask, lease Lease, state core.WorkflowInstanceState,
        executed, activities, timers []RawEvent, workflowEvents []WorkflowEvent) error
    ReleaseWorkflowTask(ctx context.Context, task *WorkflowTask, lease Lease) error

    // activity tasks
    ClaimActivityTasks(ctx context.Context, queues []core.Queue, worker string, lease Lease) ([]*ActivityTask, error)
    ExtendActivityTask(ctx context.Context, task *ActivityTask, lease Lease) error
    CompleteActivityTask(ctx context.Context, task *ActivityTask, lease Lease, result RawEvent) error
    ReleaseActivityTask(ctx context.Context, task *ActivityTask, lease Lease) error

    // scheduling
    CreateSchedule(ctx context.Context, schedule *engine.Schedule) error
    // ... schedules (engine.ScheduleStore, unchanged semantics)
}
```

What moved:
- `AttributeHeader` is **not** a replacement for typed attributes: decode
  (`history.DeserializeAttributes(type, body)`) happens in the **worker/client
  adapters**, *after* the port returns. That means:
  - the `offload` decorator can be implemented without type assertions;
  - the engine internals are envelope-agnostic;
  - the deterministic executor gets fully materialized `*history.Event`s, as today.
- `Lease` is a value type (`Token string`, `Attempt int`) returned by claim and
  required by extend/complete/release (§8).
- `WorkflowTask`/`ActivityTask` (engine/tasks.go) carry `Lease`.

### 4.2 One claim path, not three

v3 deletes the duplicate claim/batch/get interfaces (`engine/batch.go`,
`WorkflowTaskBatchGetter`, `ActivityTaskBatchGetter`, single-`Get*`) and keeps
**one** claim method per task kind with a batch-size argument in `Options`:

```go
ClaimWorkflowTasks(ctx, queues, worker, lease) ([]*WorkflowTask, error)
```

- Batch size is an engine/worker option, not a different interface.
- The claimer implements `FOR UPDATE SKIP LOCKED` batching directly (the v2
  `Claim*` path already does this).
- Tests and the mock implement the same one method.
- `internal/workerengine` loses its fallback branches and its two-claim-path
  duplication.

Same consolidation for optional capabilities: every capability the Postgres
adapter implements is **required** on `Backend` in v3 unless it is genuinely
optional for third-party backends (visibility, schedules, heartbeat). That is:
required = claim/extend/complete/release, lifecycle, history, signals, stats.
Optional = schedules, visibility, heartbeat, notifications, terminate.

### 4.3 Notifications

The `TaskNotifier` capability stays but becomes required for backends that
support it; workers auto-enable adaptive polling when the backend exposes it
(this is how v2 already behaves with `WithTaskNotifications`).

---

## 5. Storage design (Postgres v3)

### 5.1 Tables

From six tables to four (+ optional blob table):

| v3 table | Replaces | Contents |
|---|---|---|
| `instances` | `instances` | queue/claim row, state, promoted header fields (`workflow_name`, `input_ref`, `result_ref`), lineage (`previous_execution_id`), quarantine counters, lease token |
| `activities` | `activities` | activity queue, lease token, heartbeat pointer (heartbeat *body* is a blob) |
| `events` | `pending_events` + `history` + `attributes` | one immutable row per event: `event_id`, `sequence_id`, `event_type`, `header jsonb`, `body bytea` (inline or envelope), `visible_at`, `committed_at` |
| `schedules` | `schedules` | durable triggers, lease token, `max_catchup_runs` |
| `blobs` (optional) | — | `digest text PRIMARY KEY`, `data bytea`, `created_at`; only when using the in-Postgres blob store |

Key changes:

- **`pending_events` + `history` merge into `events`.**
  `committed_at IS NULL` = pending, otherwise committed. One index on
  `(instance_id, execution_id, sequence_id)`, one partial index on
  `(instance_id, execution_id) WHERE committed_at IS NULL`. This kills the
  "which table do I read" split and halves the row count per event.
- **`attributes` folds into the `events.body` column.**
  No 1:1 side table, no `LEFT JOIN` in claim/history reads, no separate
  attributes cleanup in `removeWorkflowInstance`. The body column holds the
  inline payload or the envelope (§6). `body` is `bytea` and TOAST handles
  medium payloads; large ones become envelopes.
- **Promoted columns become references.**
  `instances.input`/`result`/`error` keep their role (cheap instance list/detail)
  but store the same envelope format as event bodies, so a 10 MB input does not
  bloat the row.
- **`events` is append-only**; a committed event is never updated except
  `committed_at` on the task commit (one `UPDATE ... WHERE committed_at IS NULL`).
  No history rewrite on complete.

### 5.2 Event header

`header jsonb` holds the small, indexed fields the engine reads without decoding
the body:

```json
{"queue":"default","workflow":"OrderWorkflow","activity":"Charge","activity_id":"...",
 "seq":42,"schedule_event_id":7,"source":{"instance":"...","execution":"..."}}
```

Indexes:
- `events (instance_id, execution_id, sequence_id)` — history replay, paging
- `events (instance_id, execution_id) WHERE committed_at IS NULL` — pending reads
- `events (event_type) WHERE event_type IN (...)` where useful
- `instances (queue, id) WHERE state = 0 AND completed_at IS NULL` (claim)
- `activities (queue, id)` (claim), `(queue)` (stats)
- `instances (created_at DESC, instance_id DESC, execution_id DESC)` (list)
- `instances (completed_at, id) WHERE completed_at IS NOT NULL` (retention)
- `schedules (next_run_at) WHERE enabled`

The v2 index set (000007–000019) carries over with the same shape; the duplicate
indexes (see §10) are dropped.

### 5.3 Identifier types

- `event_id`, `execution_id`, `activity_id`: `uuid` columns (16 bytes) instead of
  `varchar(128)`.
- `instance_id`: stays `varchar(256)` (user controlled), validated at the API
  boundary.

---

## 6. Payload offloading (`BlobStore` + envelope)

### 6.1 The port

```go
// engine/blob

type Digest [32]byte

type Ref struct {
    Store  string
    Key    string
    Digest Digest
    Size   int64
}

type Store interface {
    Put(ctx context.Context, key string, data []byte) error // create-only, idempotent
    Get(ctx context.Context, key string) ([]byte, error)    // ErrNotFound
}

type Deleter interface { Delete(ctx context.Context, key string) error }
type Lister  interface { List(ctx context.Context, prefix string, fn func(key string) error) error }
```

Adapters: `blobstore/memory` (tests), `blobstore/fs` (dev/single node),
`blobstore/s3` (production), `blobstore/postgres` (in-DB `blobs` table, the
no-extra-infra option).

### 6.2 Envelope format

The envelope is a small JSON object stored in `events.body` (or a promoted
column):

```json
{"__blob_ref":{"key":"b1/zstd/sha256:9f3c...","v":1,"codec":"zstd",
  "raw_size":48213,"size":9120,"event_type":12}}
```

Rules:
- A body is an envelope **iff** it is a JSON object whose only key is
  `__blob_ref` (cheap prefix check, then decode).
- `v` is the envelope version; unknown versions fail loudly.
- `key` is content-addressed: `b1/<codec>/sha256:<hex>` (execution-scoped
  prefixes optional, see §6.4).
- Inline bodies are unchanged; a body that legitimately looks like an envelope is
  escaped by wrapping it inline (`{"__inline": ...}`).

### 6.3 Offload threshold

Per-backend option: `OffloadThreshold` (default 8 KiB), `MaxLogicalPayload`
(default 64 MiB). Below threshold → inline. Above → blob + envelope. Size
accounting for quotas (`MaxPendingSignalBytes`, history-size caps) counts
`raw_size` from the envelope, never the envelope's own size.

### 6.4 Replay safety

- Blobs are **immutable and content-addressed**. The same bytes always hash to
  the same key.
- Hydration verifies `sha256` and `raw_size` before returning; a mismatch is a
  hard error, never a silent value.
- Hydration happens **before** the executor or client sees the event: a missing
  or corrupt blob fails the *task attempt* (retry, then quarantine), never a
  workflow decision.
- The store is read through a byte-bounded in-process cache keyed by
  `(store, digest)`; cache misses and evictions affect latency only.
- Keys are scoped per execution (`execution/<instance-id>/<execution-id>/...`)
  so that retention can delete a finished execution's blobs by prefix, and
  `ContinueAsNew` generations expire independently. Cross-execution dedup is an
  optional optimization via content-addressed global keys + a reference ledger
  (out of scope for v3.0).

### 6.5 Where offloading is wired

`offload.Wrap(backend, store, opts)` returns a `Backend` decorator:

- write methods: serialize → if `len(body) >= threshold`, `Put`, replace body
  with envelope → call inner backend;
- read methods: call inner → for each envelope body, `Get`, verify, replace with
  the raw body → return.

Because the port speaks `RawEvent`, the decorator is type-agnostic and small
(~300 lines). The deterministic executor is untouched.

### 6.6 Retention and GC

- Blob keys are execution-scoped, so retention (which already deletes finished
  instances) deletes `execution/<instance>/<execution>/*` with the instance.
- Blobs are deleted **after** the instance row is gone, via the existing
  maintenance loop; a grace window ≥ `DrainTimeout + lock timeout` avoids deleting
  a blob an in-flight task is about to hydrate.
- In-flight tasks and active executions never have their blobs collected.
- Orphan blobs from failed writes are swept by age (`created_at < now - grace`).

---

## 7. Storage contract: `Backend` capability inventory

| Capability | v2 | v3 |
|---|---|---|
| Create / cancel / remove instance | required | required |
| Get state, history (full/page) | `HistoryPager` optional | required |
| Signal | required | required |
| Claim / extend / complete workflow task | `Backend` + `Claimer` + `BatchGetter` | **one** `ClaimWorkflowTasks` etc. required |
| Claim / extend / complete activity task | same | **one** `ClaimActivityTasks` etc. required |
| Release task (graceful yield) | — | required (no-op for in-memory backends) |
| SignalWithStart | optional | required |
| Terminate | optional | required (or `ErrNotSupported` consistently) |
| Notifications | optional | optional, auto-detected |
| Schedules | optional `ScheduleStore` | optional |
| Visibility (list/filter) | optional | optional |
| Heartbeat | optional | optional |
| Quarantine / rescue counters | optional | required |
| Lease token | — | required (§8) |

The goal is that a backend implementer writes **one** method per operation, and
the worker never branches on "can this backend do X" for the core loop.

---

## 8. Concurrency, leases, and fencing

Carried over from the v2.3.0 plan (and made mandatory in v3):

- **Per-claim lease token**: claim sets `lease_token = gen_random_uuid()` and
  increments `attempt`. Every extend/heartbeat/complete/release matches
  `lease_token = $token`.
- **Database-time leases**: `locked_until = clock_timestamp() + interval`,
  expiry checks `locked_until > clock_timestamp()`. No worker wall-clock in lease
  arithmetic.
- **Graceful release**: `release` clears `locked_until`, `lease_token`, and (for
  workflows) `sticky_until`.
- **Quarantine**: only expired leases and task failures count toward
  `task_rescue_count`; a graceful release never does.
- **Sticky affinity**: sticky routing uses `worker` as a hint but ownership uses
  the lease token; a shared `worker` name can never let a stale task complete.
- **Scheduler leases**: same token model on `schedules` (claim → token → advance
  CAS on `next_run_at`).

---

## 9. Worker engine simplification

- One claim call path per task kind, one completion path, one release path.
- Worker options become a value type: `DefaultOptions.With(...)` returns a copy,
  never mutating the global default; `worker.New(backend, opts)` returns
  `(*Worker, error)`.
- `New` panics are gone: `postgres.New`/`NewWithDB` return `(T, error)`.
- Drain: `DrainTimeout` cancels in-flight tasks and releases their leases; hooks
  implementing `io.Closer` close during `WaitForCompletion`.
- `TaskStuckHandler` / `MaxStuckReplacements` keep their semantics.

---

## 10. Scheduler v3

- `ScheduleSpec` gains `MaxCatchupRuns` (0 = unlimited, negative = error).
- Catch-up is **stateless**: count missed occurrences from `next_run_at`,
  `trigger`, and `now`; if over cap, fast-forward `next_run_at` past `now`
  instead of firing N times. Deterministic across replicas.
- Overlap policies: `Skip`, `Allow`, `BufferOne`, `CancelOther` (post-v3,
  schema already supports the enum).
- Schedules get the same `lease_token` + database-time lease treatment.

---

## 11. Workflow authoring changes (minimal)

- The `workflow.*` / `activity.*` APIs are unchanged.
- `ContinueAsNew` stays explicit. The only addition: a `workflow.ContinueAsNew`
  call with structured input is unchanged, but the engine now records
  `previous_execution_id` as a first-class column and exposes a lineage query:

```go
// engine.Visibility or client
GetExecutionLineage(ctx, instanceID) ([]ExecutionRef, error)
```

  Used by the dashboard chain view and by `GetWorkflowResult` (which can follow
  a ContinueAsNew chain instead of returning the old execution's result).
- `client.GetWorkflowResult` / `WaitForWorkflowInstance` follow the chain:
  - if the instance is in `ContinuedAsNew`, keep waiting on the newest
    execution (or return a typed `ErrContinuedAsNew` when the chain is broken).
  - this fixes the v2 behavior that returns the *previous* execution's result.

---

## 12. Dashboard / diag / client API

- **Lineage view**: `GET /api/instances/{instanceID}/executions` returns the
  chain ordered by `created_at`; dashboard shows prev/next links plus a timeline.
- **Envelope-aware reads**: the dashboard resolves `__blob_ref` through the same
  `BlobStore` (a backend method, so the UI never talks to the blob store
  directly).
- **Bulk operations**: batch signal/cancel/terminate/remove stay; v3 may add
  `BatchSignalWithStart` once the backend supports it.
- **Security**: same-origin checks, Content-Type enforcement, body limits,
  same warning when `Auth == nil`. No changes.

---

## 13. Migration & cutover v2 → v3

v2 and v3 cannot share a database schema (the `events` table does not exist in
v2). The cutover is a **read-compatible rolling migration**, not an in-place
`ALTER`:

1. **v3 ships with a legacy reader.** A `postgres` adapter can read v2 tables
   (`pending_events`, `history`, `attributes`) and serve them as `RawEvent`s to
   the engine, while new executions are written to the v3 `events` table.
   This is the same dual-format idea as the envelope resolver:
   - old rows: `(history ∪ pending_events) ⋈ attributes` → `RawEvent`;
   - new rows: `events` → `RawEvent`.
2. **Phase A — deploy v3 readers** for a migration window; all old executions
   keep running on legacy tables; new executions start on `events`.
3. **Phase B — retention drains legacy rows.** No bulk rewrite. Once no legacy
   executions remain (after the configured retention period and operator
   confirmation), drop `pending_events`, `history`, `attributes` in one final
   migration.
4. **Envelope writes** are gated by an option and enabled after the reader is
   rolled out everywhere (same reader-first order as v2.3.0).

For users who do not need the blob offloading: v3 works with inline bodies
(`body` holds exactly what `attributes.data` held in v2, plus the header).

Schema migrations:
- `000020` (v2.3.0): lease tokens.
- `000021` (v2.4.0): max_catchup_runs.
- v3: `events`, `blobs`, `schedules` lease token, `uuid` columns; `attributes`
  dropped only in the final phase.

---

## 14. Phased delivery

| Phase | Scope | Exit criteria |
|---|---|---|
| 1 | Port + storage: `RawEvent`, `Backend` v3, one claim path | existing e2e suite passes against the new port |
| 2 | Schema v3: `events`, header, inline body, dual reader | full integration tests green; legacy reader tests |
| 3 | Lease tokens + DB-time leases + release (from v2.3.0) | zombie/fencing/skew tests |
| 4 | `engine/blob`, `offload` decorator, `blobstore/postgres` | offload/hydrate e2e, replay determinism, GC tests |
| 5 | Worker/client constructors return errors; options value type | no panics in `New`; samples updated |
| 6 | Scheduler v3 (catch-up cap, fencing) | schedule e2e + failover tests |
| 7 | Lineage query + dashboard chain view + `GetWorkflowResult` chain fix | UI + API tests |
| 8 | Docs, migration guide, drop legacy tables | docs site rebuilt; migration walkthrough |

Each phase is independently shippable on the v3 branch; no phase requires the
next.

---

## 15. Risks / open questions

1. **`events` row growth.** Merging `pending_events`+`history` means a single hot
   table; retention must stay aggressive. Keep the partial pending index small.
2. **Blob store consistency.** Envelope writes are not transactional with
   Postgres. Accepted invariant: blob first, then row (orphan blobs are GC'd).
3. **In-DB blob table size.** Users without an external store can use
   `blobstore/postgres`, but TOAST handles large `bytea` best with moderate
   thresholds; document limits and the external-store upgrade path.
4. **Dual reader complexity.** The legacy reader is temporary code; keep it in
   one file (`postgres/legacy_read.go`) and delete it in the final phase.
5. **`GetWorkflowResult` chain semantics.** Waiting across ContinueAsNew needs a
   clear timeout/error story; propose `ErrContinuedAsNew` as an opt-in.
6. **API churn.** v3 is a major bump; provide a short v2→v3 migration guide and
   keep the v2 branch/tag intact.

---

## 16. What v3 does NOT try to do

- No automatic ContinueAsNew / implicit compaction.
- No multi-backend abstraction (Postgres only).
- No auth layer in dashboard/diag (still wrap with your own middleware).
- No change to determinism rules or the analyzer contract.
