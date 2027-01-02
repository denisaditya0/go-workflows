# v3 Decision Records (ADR)

Status: **proposal** — the decisions behind `docs/design-v3.md`,
`docs/design-v3-features.md`, and `docs/design-v3-releases.md`, recorded in
ADR form. Each entry: context, decision, consequences, alternatives rejected.

---

## ADR-001 — The backend port speaks raw event bytes (`RawEvent`)

- **Status:** proposed for v3.0.0
- **Context:** v2's `engine.Backend` exchanges typed `*history.Event` with an
  `Attributes any`. Payload transformation (compression, encryption, offloading)
  would otherwise need per-event-type logic or would have to live in the
  converter, which runs inside deterministic workflow code and has no I/O or
  context.
- **Decision:** The port exchanges `RawEvent` (`header` + opaque `body []byte`).
  Typed `Attributes` are decoded above the port (worker/client adapters).
- **Consequences:** storage features become type-agnostic decorators; the
  deterministic executor is unchanged (it still sees typed events); backend
  implementers must not parse the body.
- **Alternatives rejected:** keep the typed port and add per-type offload
  hooks; move serialization (and I/O) into `converter.Converter`.

## ADR-002 — One append-only `events` table

- **Status:** proposed for v3.0.0
- **Context:** v2 stores events across `pending_events`, `history`, and a 1:1
  `attributes` side table — three tables, two rows per event, joins on every
  read.
- **Decision:** merge into one `events` table: `committed_at IS NULL` marks
  pending, `body` holds inline payload or an envelope, `header jsonb` holds the
  small queryable fields (queue, workflow/activity name, sequence).
- **Consequences:** half the rows, one index family, no attributes join;
  `events` becomes the hot table, so retention must stay aggressive and the
  pending partial index must stay small.
- **Alternatives rejected:** keep three tables and add partitioning;
  store an entire history as one blob per instance.

## ADR-003 — Content-addressed blob offload

- **Status:** proposed for v3.0.0
- **Context:** large inputs (RAG documents, batch datasets) bloat Postgres and
  make replay slow.
- **Decision:** `engine/blob.Store` interface + an `offload` backend decorator;
  bodies ≥ threshold (default 8 KiB) are replaced by an envelope
  `{"__blob_ref": {...}}` naming an immutable, SHA-256 content-addressed blob.
  Adapters: `memory`, `fs`, `postgres` (in-DB `blobs` table), `s3`.
- **Consequences:** Postgres rows stay small; replay stays deterministic (bytes
  are immutable and verified); users without S3 can use the in-DB store; blob
  writes happen before the row commit (orphans are GC'd).
- **Alternatives rejected:** always require an external object store; rely on
  TOAST only; transparent compression only.

## ADR-004 — Per-claim lease tokens, DB-time leases, graceful release

- **Status:** proposed for v3.0.0 (from the v2.3.0 plan)
- **Context:** ownership is checked with a reusable `worker` string, which two
  processes can share (StatefulSet ordinals, copied config). Lease math uses
  each worker's wall clock. SIGTERM leaves tasks locked for the full timeout.
- **Decision:** each claim gets a `lease_token` UUID (and `attempt`); every
  extend/heartbeat/complete/release matches it; all lease math uses Postgres
  `clock_timestamp()`; `Release*Task` on graceful drain; `worker` becomes a
  label.
- **Consequences:** a stale worker cannot complete or renew a reclaimed task;
  clock skew cannot expire live leases; rolling restarts free work immediately;
  graceful releases do not count toward quarantine.
- **Alternatives rejected:** document "worker names must be unique"; heartbeat
  alone as fencing; local-clock leases.

## ADR-005 — One claim path per task kind

- **Status:** proposed for v3.0.0
- **Context:** v2 has three overlapping claim paths (`Claim*`, `*BatchGetter`,
  single-`Get*`), duplicated fallbacks in the worker engine, and a mock that
  doesn't implement the optional capabilities.
- **Decision:** one `ClaimWorkflowTasks` / `ClaimActivityTasks` per kind, with
  batch size as an option; delete `engine/batch.go` and the duplicate
  interfaces.
- **Consequences:** implementers write one method; the worker loses its
  fallback branches; tests cover the same path production uses.
- **Alternatives rejected:** keep the fallbacks for third-party backends.

## ADR-006 — Error-returning constructors; options are value types

- **Status:** proposed for v3.0.0 (additive in v2.4.0 if that ships first)
- **Context:** `postgres.New`, `worker.New`, etc. panic on configuration or
  backend errors; `DefaultOptions` is a mutable package global that `New`
  can mutate.
- **Decision:** constructors return `(T, error)`; `DefaultOptions.With(...)`
  returns a copy; no panics on invalid options.
- **Consequences:** apps can fail fast with a clear message; no global
  mutation; a small source break (v3 already is one).
- **Alternatives rejected:** keep panics and add `Must*` wrappers only.

## ADR-007 — Message-passing trio: Signals, Queries, Updates

- **Status:** proposed for v3.0.0
- **Context:** v2 has signals only; operators and agents need synchronous reads
  (queries) and validated synchronous writes (updates).
- **Decision:** add `workflow.SetQueryHandler` + `client.QueryWorkflow` (no
  history event, read-only, served from replayed/pinned state) and
  `workflow.SetUpdateHandler` + `client.UpdateWorkflow` (durable
  `UpdateRequested`/`Completed` events, `request_id` idempotency, optional
  validators).
- **Consequences:** temporal-style message model; queries never mutate history;
  updates are auditable in history; the analyzer must reject commands inside
  query handlers.
- **Alternatives rejected:** signals-only with dashboard polling; queries
  recorded as history events.

## ADR-008 — Versioning via `workflow.GetVersion` patches

- **Status:** proposed for v3.0.0
- **Context:** workflow code changes break replay; today the answer is
  side-by-side deployments and queues.
- **Decision:** `workflow.GetVersion(ctx, changeID, min, max)` appends a
  `PatchMarker` event on first execution and replays the recorded version;
  change IDs must be string literals (analyzer rule); queues still support
  worker-version routing.
- **Consequences:** one binary can evolve workflows safely; old branches stay
  until no old executions remain.
- **Alternatives rejected:** mandatory workflow-version-at-start only; no
  patching at all.

## ADR-009 — `ContinueAsNew` stays explicit

- **Status:** proposed for v3.0.0 (decision confirmed, not changed)
- **Context:** engine-driven automatic continuation was considered to bound
  history size without developer effort.
- **Decision:** keep `ContinueAsNew` explicit in workflow code. Add lineage
  (`previous_execution_id`, `GetExecutionLineage`) and make
  `GetWorkflowResult` follow the chain instead of returning the previous
  execution's result.
- **Consequences:** state extraction stays explicit (compiled Go cannot
  introspect a goroutine's stack); history compaction is predictable and
  testable.
- **Alternatives rejected:** automatic ContinueAsNew on a history threshold;
  implicit state checkpointing.

## ADR-010 — Domain-neutral core; agentic layer as an optional module

- **Status:** proposed for v3.x (see `docs/design-agentic.md`)
- **Context:** durable execution is a good substrate for AI agents
  (long-running sessions, tool calls, approvals), and other engines ship LLM/MCP
  task types (Conductor). Putting model SDKs in the engine would drag
  dependencies into every consumer and tie the core to changing AI APIs.
- **Decision:** keep the engine domain-neutral. Provide an optional
  `agent` module/package (proposed v3.3) built only on v3 primitives
  (activities = model/tool calls, updates/awakeables = approvals, blobs =
  context, scheduler/triggers = reactive sessions, concurrency keys/quotas =
  budgets). No provider SDK in the root module.
- **Consequences:** users choose whether to depend on agent helpers; the core
  stays small.
- **Alternatives rejected:** built-in LLM/MCP task types in the engine
  (Conductor-style); a separate agent runtime.

## ADR-011 — Additive migrations + dual-format reader for v2→v3 cutover

- **Status:** proposed for v3.0.0
- **Context:** the v3 schema (`events`, blob envelopes, uuid ids) is not
  compatible with v2 tables in place.
- **Decision:** ship a temporary legacy reader that serves v2
  `pending_events ∪ history ⋈ attributes` as `RawEvent`s while new executions
  write the `events` table; envelope writes are gated reader-first; drop the
  old tables only after retention drains all legacy executions.
- **Consequences:** rolling cutover with no downtime and no bulk rewrite; the
  legacy reader is one file to delete later.
- **Alternatives rejected:** offline export/import; an in-place schema
  rewrite.

## ADR-012 — PostgreSQL only; no external orchestrator or broker

- **Status:** accepted (fork identity)
- **Context:** the fork exists to be a single-database engine.
- **Decision:** keep Postgres as the only backend and the only infrastructure.
  Notifications, scheduling, leasing, and triggers all live in Postgres.
- **Consequences:** simple operations; the database is the scaling limit and
  the blast radius.
- **Alternatives rejected:** adding Redis/Kafka/queue brokers; a separate
  orchestrator service.

## ADR-013 — Stateless scheduler catch-up cap

- **Status:** proposed for v3.0.0 (from the v2.4.0 plan)
- **Context:** `ScheduleCatchupAll` can fire every missed occurrence after
  downtime, flooding downstream systems.
- **Decision:** `MaxCatchupRuns` is computed statelessly from persisted
  `next_run_at`, trigger, and `now`; over the cap, fast-forward `next_run_at`
  past `now`. No in-memory counters (multi-process safe).
- **Consequences:** deterministic, restart-safe, and bounds resync time.
- **Alternatives rejected:** in-memory counters; queueing missed fires.

## ADR-014 — No keyed virtual-object state in core

- **Status:** accepted (v3 scope)
- **Context:** Restate-style Virtual Objects offer per-key state with
  single-writer semantics.
- **Decision:** do not add a separate state primitive. Document the pattern:
  one active workflow execution per instance ID (`instance_id = key`, enforced
  by the unique active index) plus signals/queries/updates for messages and
  reads.
- **Consequences:** no new consistency model; the workflow history and the
  instance row are the state.
- **Alternatives rejected:** a keyed KV store inside the engine.
