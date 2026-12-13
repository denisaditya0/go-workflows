# Handoff — post v1.18.2 (created 2026-12-13)

Self-contained context for the next agent/session. Read this first; it
replaces the need to re-read the full planning conversation.

Repo: `github.com/denisaditya0/go-workflows` — durable workflow library,
single PostgreSQL backend, Temporal/Cadence-inspired, code-first (no
no-code UI). See `AGENTS.md` for build/test/lint commands and durations.

---

## 1. Current state (verified 2026-12-13)

- Working tree **clean**; HEAD at `v1.20.0` (`0a4cc59`) or later.
- ✅ **All releases through `v1.20.0` are tagged and published** with annotated
  tags per `docs/releasing.md`. An earlier note in this file claimed the
  v1.18.x tags were missing — that was a false alarm: `git describe` *without*
  `--tags` ignores lightweight tags, and `gh release create` had made the
  first seven tags lightweight; they existed all along, pointed at the right
  commits, and were later converted to annotated (force-pushing the tag refs
  left every GitHub Release attached). Release notes for every version live
  under `docs/release-notes/`.
- Full release history: `docs/release-notes/` (per-version, keep the
  convention for every release).

### What shipped in the 1.18.x line (do NOT redo)

| Release | Content | Commit |
|---|---|---|
| 1.18.0 | **Secure-by-default:** worker concurrency capped at 100 (`MaxParallel*`, `0`=cap, negative=unlimited), `WithMaxPayloadSize` default 1 MiB (enforced write+decode), Postgres `sslmode` default `disable`→`prefer` | `be2dd13` |
| 1.18.1 | Sample DB-name identifier validation (closes DDL injection), toolchain 1.27.5, **`govulncheck` CI job** (both modules), trust-model docs on `SignalWorkflow`, gob-sample panic hardening | `f6434df` |
| 1.18.2 | CI/test only: flaky `Test_Cache_Evict` fix, gofmt, Actions v7 | `71f6223`, `bc23a8e` |
| 1.19.0 | **Perf HIGH:** activity claim index migration `000014` (EXPLAIN: ~868 → ~11 rows heap-fetched per claim), idle polling backoff default (2s w/o notifications / 30s with; negative = off), batched promoted-column reads inside the claim transaction | `601ffe2` |
| 1.20.0 | **Perf MEDIUM:** NOTIFY fan-out per `TaskReady` subscriber (was one shared channel → lost wake-ups), pool defaults 20 open/10 idle (was unlimited/2), stats index `000015` (EXPLAIN: seq scan 2237 → index-only 54), bench `-batch`/`-workers`/`timer` scenario + claim-duration metrics | `0a4cc59` |
| pre-1.18 | Diag/dashboard `Options.Auth` + loopback samples + error sanitization + ILIKE escape (`0ff95a4`), credentials out of repo (`4bd08c5`), conn pool options (`714324f`), clamp listing/metrics (`ba40c0a`) | — |

Note: the earlier plan's "warning days" (warn in 1.18.x, flip in 1.19.0)
was **superseded** — defaults were flipped directly in 1.18.0 with opt-out
escape hatches (`WithSSLMode("disable")`, `WithMaxPayloadSize(0)`, negative
concurrency). No deprecation warnings are currently emitted.

---

## 2. Open work — prioritized

### Tier 1 — small, ship early in 1.18.3 (or 1.19.0 if behavior-changing)

1. **Doc/code drift (hours):** ✅ **DONE** (both fixed):
   - `docs/decisions.md` claimed `MaxWorkflowTaskAttempts` "defaults to 0
     (disabled)"; corrected — the real default is **10** since v1.17.3 (see
     `docs/release-notes/v1.17.3.md`, `backend/options.go`).
   - `docs/decisions.md` claimed the `goworkflows` analyzer was
     disabled/version-incompatible; corrected — CI runs it as a standalone
     binary on every push, and only the `golangci-lint custom` plugin path
     (`make lint`) is platform-limited (Go plugins don't build on Windows).
2. **Auth-required diag/dashboard (policy change → probably 1.19.0):**
   `Options.Auth` exists and warns when nil, but still serves unauthenticated
   raw payloads + cancel/terminate actions. Options: refuse to start unless
   `Auth` set or explicit `AllowUnauthenticated()`.
3. **`sslmode`:** 1.18.0 went to `prefer`, not `require`. Decide whether
   `require` + `WithInsecure()` is worth a 1.19 flip (verify-full is the
   strict option; `pgenv` DSNs follow the same default).

### Tier 2 — correctness, greenfield (no legacy, never attempted)

Verified via git pickaxe: `StartToClose` etc. have **zero hits, ever**.

4. **Activity timeouts** — add `ScheduleToStart`/`StartToClose`/
   `ScheduleToClose` to `workflow.ActivityOptions` (currently only `Queue`
   + `RetryOptions`). Must default to **disabled = current lease behavior**
   so it's non-breaking. Critical bug-class today: activity lease
   (`ActivityLockTimeout`, 2 min) expiry → another worker silently re-runs
   the activity (at-least-once duplicate side effects).
5. **Activity progress/heartbeat API** — existing heartbeat machinery is
   *worker lock-renewal only* (`internal/workerengine/worker.go`, 25 s
   default). There is no activity-level `Heartbeat(details)` and no
   in-flight activity cancellation. Long tool/LLM calls can't report
   progress or be interrupted. History shows upstream churn here
   (commits around #423, #396, #271) — settled on lock renewal; don't
   conflate the two.
6. **Workflow execution timeout** — none exists. Add opt-in, **default off**
   (no timeout is a feature for multi-day human-in-the-loop signal waits).

### Tier 3 — operability

7. **Prometheus exporter** — `backend/metrics` interface + full
   `internal/common/metrickeys` set already exist; default is noop; only
   in-repo implementation is `bench/metrics.go`. OTel was **deliberately
   removed** (see §3). Ship Prometheus as opt-in to respect the repo's
   opt-in-everything convention.
8. **Actor identity + audit recipe** — `middleware` hooks are the
   documented seam but no "who" exists to record; document a recipe
   (client middleware + contextpropagator carrying tenant/user into hooks).
9. **Per-queue rate limiting** — zero rate-limit code exists anywhere.
   Queues (`core/queue.go`) + claim path are the natural insertion point.
10. **Rate-limit retry convention** — docs + optional `IsRateLimit(err)`
    helper; retry/backoff machinery already exists
    (`workflow/retries.go`, deterministic ±10% jitter).

### Tier 4 — build only on demand

- Payload blob offload/compression (JSON-only converter; gob/protobuf
  explicitly deferred pending perf data — `docs/decisions.md`).
- History partitioning/sharding (single `instances`/`history` tables).
- Dedicated timer subsystem (timers ride the claim scan via
  `pending_events.visible_at` + partial index; fine at moderate scale).
- `QueryWorkflow`-style API (metadata JSONB+GIN exists, unused as query API).
- Replay CLI (only in-process `Replaying()` + `tester`).
- Saga/compensation primitives.

---

## 3. Deliberately decided — DO NOT reopen without a new reason

| Decision | Commit / doc | Rationale on record |
|---|---|---|
| **No tracing/OTel** | `dd3d91f` "Rename module and remove OpenTelemetry" | Removed end-to-end intentionally; `TraceStarted` events in old histories replay as no-op. Revisit only as a *middleware recipe*, never core. |
| **No durable chaining** | `9038b17` "Replace durable chaining with event hooks" | Durable `ChainStore` (tables + leases) was *replaced by* in-process best-effort hooks; lossy-by-design is documented (`docs/chains.md`, `docs/decisions.md`). Durability requirement → point to subworkflows. |
| **No versioning/GetVersion** | `docs/source/includes/_faq.md` | Intentional; mitigation = side-by-side deploys + queue routing. |
| **Quarantine opt-in semantics** | `docs/decisions.md` §quarantine | `MaxWorkflowTaskAttempts` >0 enables counting; default is 10 since v1.17.3 (doc drift in §2.1 is the only issue). |
| **Single worker mode** | added `35ed2b6`, removed `4b459c5` | Dead end, correctly pruned — don't resurrect. |

---

## 4. Agentic-workflow context (background, low priority)

The "agentic AI workflows" interest was researched but **not committed** —
traditional code-first workflows remain the product. Findings:

- The kernel already supports the durable patterns: journal+resume (history
  + replay), multi-day HITL waits (signals, no execution timeout),
  addressable runs (`SpawnWorkflow` deterministic IDs), queue isolation,
  cron polling loops.
- Agent-blocking gaps = **Tier 2 items above** (timeouts, heartbeat,
  cancellation) — they converge; agents add urgency, not new work.
- Market gap worth noting: **cost/token budgets** as a first-class primitive
  (no engine has it; could use `SideEffect`-recorded counters — candidate
  showcase for 1.19, not parity work).
- Streaming token-by-token must NEVER go through workflow replay/history;
  activity-owned SSE works today undocumented; out-of-band topic = later.
- If agent recipes are written: approval-wait = signal + timer + escalation
  (all primitives exist), rate-limit retry mapping (429 retryable / 4xx
  permanent via `NewPermanentError`).

---

## 5. Validation before any release

Per `AGENTS.md` (durations are typical):

1. `go build -v ./...` (~40 s)
2. `go test -short -timeout 120s -race -count 1 ./...` (~45 s; 1 known
   non-critical tester failure allowed historically)
3. `make lint` (~12 s) — requires custom analyzer plugin build
4. `make fmt`
5. Run `samples/simple` end to end (expects "Workflow finished. Result: 59";
   needs `docker compose up -d` + `.env` with `POSTGRES_PASSWORD`)
6. CI (`.github/workflows/ci.yml`): build, vet, gofmt, short tests,
   govulncheck (both modules), workflow analyzer, full Postgres `-race`
   suite — all green as of `v1.20.0` (push-triggered runs; GitHub had
   briefly disabled workflows on the fork, which is why an earlier run
   history showed a gap).

Conventions: opt-in for anything that changes defaults (see
`WithTaskNotifications`, `WithMaxPayloadSize` patterns); release notes file
per version; parameterized SQL only; validate identifiers with regex
allowlists (never interpolate untrusted names into DDL — see 1.18.1 fix).
