# Handoff: v2.3.0 & v2.4.0 Release & Implementation Roadmap

Snapshot written: January 2, 2027, branch `v2` / `main`.

## 1. v2.3.0: Fencing & Graceful Shutdown (Production Hardening)
The immediate focus is to make the engine safe for multi-replica Kubernetes environments.

- **Fencing (Additive):** 
    - Migration `000020`: Add `lease_token` (UUID) and `attempt` (integer) to `instances` and `activities` tables.
    - All `Extend`, `Heartbeat`, and `Complete` calls must match the `lease_token`.
    - Move all lease arithmetic (`locked_until` calculation) to use database time (`clock_timestamp()`) to defeat clock skew across containers.
- **Graceful Shutdown:** 
    - Expose `ReleaseActivityTask` / `ReleaseWorkflowTask` backend interfaces to explicitly yield locks on shutdown.
    - Update worker to use `signal.NotifyContext(..., syscall.SIGTERM)`.
    - Graceful release (`Release...`) on shutdown avoids locking tasks for the full timeout and ensures `task_rescue_count` isn't incremented, preventing false-positive quarantines.

## 2. v2.4.0: Ergonomics & Operational Safety
The final bridge before the v3 rewrite.

- **Unified Worker Initialization:** Add error-returning constructors (`OpenWorker`, `OpenBackend`) to avoid `panic` during startup; keep existing `New` constructors as deprecated wrappers.
- **Registration Sanity Checker:** Advisory startup check to warn about unregistered workflows/schedules. Scoped to current worker queue/role; strictly opt-in failure mode.
- **Production-Ready Sample:** Add `samples/production-ready/` (Gold Standard template) demonstrating `slog`, graceful shutdown, metrics, and DB pool configuration.
- **Bounded Scheduler Catch-up:** Add `MaxCatchupRuns` to `ScheduleSpec` (Migration `000021`). Implement stateless catch-up logic (calculates missed fires from `NextRunAt` + `now`, caps at `MaxCatchupRuns`) to prevent "thundering herd" after extended downtime.

## 3. v3.0.0: Blob-Centric Engine (The Redesign)
The structural overhaul to fix PostgreSQL storage bloat. Full design in
[`docs/design-v3.md`](design-v3.md) (storage/port),
[`docs/design-v3-features.md`](design-v3-features.md) (feature architecture:
queries/updates, patching, saga/map, priority, concurrency keys, OTel,
lineage, plus the cross-framework survey), and
[`docs/design-v3-releases.md`](design-v3-releases.md) (per-release detail for
v3.0.0 / v3.1.0 / v3.2.0), [`docs/adr-v3.md`](adr-v3.md) (decision records),
and [`docs/design-agentic.md`](design-agentic.md) (v3.3 agentic layer
candidate).

- **Persistence Middleware (`Blobber`):** Wrap `engine.Backend` to transparently offload payloads > ~8KiB into an external `BlobStore` (or a `blobs` Postgres side-table).
- **Log-Structured Storage:** `pending_events` + `history` + `attributes` collapse into a single `events` table (`header jsonb` + inline-or-envelope `body`); claim path and optional capabilities consolidated.
- **Transparent Hydration:** The backend handles envelope detection (`__blob_ref` keys) and transparently hydrates payloads before the executor or client sees them, maintaining replay determinism.
- **Schema:** Transitions to blob-based storage via an append-only log, allowing historical tables to drain out via existing retention policies without downtime-inducing rewrites.

## 3a. v2.5.0: Dashboard/Diag Lineage (bridge)
- **Execution lineage view:** `GET /api/instances/{instanceID}/executions` + prev/next links in the diag UI for `ContinueAsNew` chains (survives the v3 rewrite; only relies on `previous_execution_id`).
- Envelope-aware dashboard reads once blob offloading exists.

---

## 4. Development Summary

- **Documentation:** MkDocs Material site is live at `docsite/`, auto-deploying via GHA.
- **Registry Lock:** Refactored `Registry` to use `sync.RWMutex` (v2.3.0 milestone complete).
- **Versioning:** Module is `github.com/denisaditya0/go-workflows/v2`.
- **Migrations:** Additive only; no data rewrites required for upcoming releases.

*Next priority: Apply v2.3.0 migration `000020` and implement the `lease_token` fencing logic.*
