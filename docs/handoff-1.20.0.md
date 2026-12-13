# Handoff — post v1.20.0 (created 2026-12-13, updated after `a76ce4a`;
supersedes handoff-1.18.2.md)

Self-contained context for the next agent/session. Read this first; it
replaces the need to re-read the full planning conversation.

Repo: `github.com/denisaditya0/go-workflows` — durable workflow library,
single PostgreSQL backend, Temporal/Cadence-inspired, code-first (no
no-code UI). See `AGENTS.md` for build/test/lint commands and durations.

---

## 1. Current state (verified 2026-12-13, post-`a76ce4a`)

- HEAD `a76ce4a` "Fix doc drift on quarantine default and analyzer status;
  add handoff doc" (1 commit past v1.20.0). Only untracked file:
  `docs/handoff-1.20.0.md` (this file) — commit or delete it.
- ✅ **Tags are current.** `v1.18.0`, `v1.18.1`, `v1.18.2`, `v1.19.0`,
  `v1.20.0` (+ `v1.17.11`, `v1.17.12`) all exist as annotated tags;
  `git describe` → `v1.20.0-1-ga76ce4a`. (A previous handoff claimed tags
  were missing — that was wrong: `git describe` without `--tags` ignores
  lightweight tags. Tags were later converted to annotated.)
- ✅ **Doc drift fixed in `a76ce4a`:** `docs/decisions.md` now states
  `MaxWorkflowTaskAttempts` defaults to **10** since v1.17.3 (opt out with
  `0`), and clarifies the determinism analyzer runs in CI on every push —
  only the golangci-lint *plugin* path (`make lint`) is platform-limited
  (Go plugins don't build on Windows).
- CI workflow filename is **`.github/workflows/ci.yml`** (not `go.yml` —
  an earlier handoff had this wrong).
- Release-notes convention: one `docs/release-notes/vX.Y.Z.md` per
  release — keep it.

### What shipped since the last handoff (do NOT redo)

| Release | Type | Content | Commit |
|---|---|---|---|
| **1.19.0** | perf | **Migration `000014`**: full `(queue,id)` activity claim index (partial index from `000013` never used — OR-predicate admits expired leases; EXPLAIN 54.2→15.4, ~868→~11 rows/claim). **Idle polling backoff on by default** (2s cap without NOTIFY, 30s with; negative = old fixed cadence). Batch claim prefetches promoted `input`/`result`/`error` columns in one query (was up to 2 SELECTs per task in the open tx) | `601ffe2` |
| **1.20.0** | perf | **Fan-out task notifications** (`TaskReady()` per-subscriber channels — was one shared channel, so a workflow poller could swallow an activity wake-up and sleep up to 30s). **Connection pool defaults bounded**: `DefaultMaxOpenConns=20`, `DefaultMaxIdleConns=10` (was unlimited/2; `0` restores). **Migration `000015`**: partial index `idx_instances_unfinished` for `GetStats` count (EXPLAIN 2237→54, ~41x). Bench: `-batch`, `-workers`, `-scenario timer`, real `Timing`/`Distribution` metrics | `0a4cc59` |
| 1.18.0–2 | security/CI | secure defaults (concurrency cap 100, payload 1 MiB, sslmode `prefer`), govulncheck CI, sample DDL-injection fix, diag auth hooks, Actions v7 | see v1.18.x notes |

Both 1.19/1.20 are **no-API-change** releases; migrations apply
automatically via `ApplyMigrations` (brief table lock — noted in notes).

### Also already done (earlier audit items — do NOT redo)

- Input validation / SQLi / ILIKE escaping / JSON trailing-data — done
  (`0ff95a4` and earlier).
- Credentials out of repo (`4bd08c5`); conn pool options (`714324f`).
- Backlog/visibility stats + documented alerting (`stats.go`, guide).
- SKIP LOCKED + leases + batch CTE claims + keyset pagination +
  denormalized promoted columns — mature.
- Quarantine for poisoned workflows (`b9def08` → `499eebe`).

---

## 2. Open work — prioritized (unchanged from 1.18.2 audit unless noted)

### Tier 1 — small, ship early

1. ~~Doc/code drift~~ ✅ **DONE in `a76ce4a`** (quarantine default → 10,
   analyzer status → runs in CI). No action. (Only leftover: decide fate of
   this untracked handoff file and the committed `handoff-1.18.2.md`.)
2. **Auth-required diag/dashboard (policy change → likely a minor):** `Options.Auth` exists and warns when nil, but still serves
   unauthenticated raw payloads + cancel/terminate actions. Proposal:
   refuse to start unless `Auth` set or explicit `AllowUnauthenticated()`.
3. **`sslmode`:** 1.18.0 went to `prefer`, not `require`. Decide whether
   a `require` + `WithInsecure()` flip is worth it (verify-full = strict).

### Tier 2 — correctness, greenfield (still never attempted)

Verified via git pickaxe as of 2026-12-13: `StartToClose` etc. have
**zero hits, ever**.

4. **Activity timeouts** — add `ScheduleToStart`/`StartToClose`/
   `ScheduleToClose` to `workflow.ActivityOptions` (currently only `Queue`
   + `RetryOptions`). Must default to **disabled = current lease behavior**
   (non-breaking, matching how 1.19/1.20 shipped behavior changes with
   opt-outs). Critical bug-class today: activity lease (`ActivityLockTimeout`,
   2 min) expiry → another worker silently re-runs the activity (duplicate
   side effects).
5. **Activity progress/heartbeat API** — existing heartbeat machinery is
   *worker lock-renewal only* (`internal/workerengine/worker.go`, 25 s).
   No activity-level `Heartbeat(details)`, no in-flight activity
   cancellation. Don't conflate with lock renewal (upstream churn around
   #423, #396, #271 settled on lock renewal).
6. **Workflow execution timeout** — none exists. Opt-in, **default off**
   (no timeout is a feature for multi-day human-in-the-loop signal waits).

### Tier 3 — operability

7. **Prometheus exporter** — still zero hits for "prometheus" anywhere.
   `backend/metrics` interface + full `metrickeys` set exist; default
   noop; only in-repo impl `bench/metrics.go` (now records
   Timing/Distribution since 1.20.0 — good foundation). OTel was
   **deliberately removed** (§3); ship Prometheus opt-in only.
8. **Actor identity + audit recipe** — `middleware` hooks are the seam but
   no "who" exists; document client-middleware + contextpropagator recipe.
9. **Per-queue rate limiting** — zero rate-limit code exists. Queues +
   claim path are the insertion point.
10. **Rate-limit retry convention** — docs + optional `IsRateLimit(err)`;
    retry machinery already exists (`workflow/retries.go`, deterministic
    jitter).

### Deferred explicitly from v1.20.0 notes (inherited backlog)

11. NOTIFY wake-up coverage at **per-poller** granularity (1.20.0 did
    per-subscriber `TaskReady()`; per-poller is the stated follow-up).
12. Additional **bench scenarios**: signals, large-history replay (only
    `basic` + `timer` exist).

### Tier 4 — build only on demand

- Payload blob offload/compression (JSON-only converter; gob/protobuf
  deferred pending perf data).
- History partitioning/sharding (single tables; notify is fan-out now but
  still one channel).
- Dedicated timer subsystem (timers ride the claim scan via
  `pending_events.visible_at`; bench now covers this path — use the data).
- `QueryWorkflow`-style API (metadata JSONB+GIN exists, unused as query API).
- Replay CLI (only in-process `Replaying()` + `tester`).
- Saga/compensation primitives.

---

## 3. Deliberately decided — DO NOT reopen without a new reason

| Decision | Commit / doc | Rationale on record |
|---|---|---|
| **No tracing/OTel** | `dd3d91f` "Rename module and remove OpenTelemetry" | Removed end-to-end intentionally; `TraceStarted` events in old histories replay as no-op. Revisit only as a *middleware recipe*, never core. |
| **No durable chaining** | `9038b17` "Replace durable chaining with event hooks" | Durable `ChainStore` replaced by in-process best-effort hooks; lossy-by-design documented (`docs/chains.md`, `docs/decisions.md`). Durability requirement → subworkflows. |
| **No versioning/GetVersion** | `docs/source/includes/_faq.md` | Intentional; mitigation = side-by-side deploys + queue routing. |
| **Single worker mode** | added `35ed2b6`, removed `4b459c5` | Dead end, correctly pruned — don't resurrect. |
| **Quarantine semantics** | `docs/decisions.md` §quarantine | Opt-in counting via `MaxWorkflowTaskAttempts > 0`; default 10 since v1.17.3 (doc corrected in `a76ce4a`). |

**Established release pattern to follow** (from 1.19/1.20): performance/
behavior changes ship as a minor with (a) an EXPLAIN/measurement A/B in
the release notes, (b) a negative/zero opt-out restoring old behavior,
(c) migration auto-applied with a noted table lock, (d) "no API changes"
headline. Match this style.

---

## 4. Agentic-workflow context (background, low priority)

Interest was researched but **not committed** — traditional code-first
workflows remain the product. Findings:

- Kernel already supports the durable patterns: journal+resume (history +
  replay), multi-day HITL waits (signals, no execution timeout),
  addressable runs (`SpawnWorkflow` deterministic IDs), queue isolation,
  cron polling loops.
- Agent-blocking gaps = **Tier 2 above** (timeouts, heartbeat,
  cancellation) — agents add urgency, not new work.
- Market gap: **cost/token budgets** as a first-class primitive (no engine
  has it; `SideEffect`-recorded counters could do it — 1.21+ showcase, not
  parity work).
- Streaming token-by-token must NEVER go through workflow replay/history;
  activity-owned SSE works today undocumented; out-of-band topic = later.
- Recipes if ever written: approval-wait = signal + timer + escalation
  (primitives exist); retry mapping 429 retryable / 4xx permanent via
  `NewPermanentError`.

---

## 5. Validation before any release

Per `AGENTS.md` (durations typical):

1. `go build -v ./...` (~40 s)
2. `go test -short -timeout 120s -race -count 1 ./...` (~45 s; 1 known
   non-critical tester failure allowed historically)
3. `make lint` (~12 s) — requires custom analyzer plugin build
4. `make fmt`
5. Run `samples/simple` end to end (expects "Workflow finished. Result: 59";
   needs `docker compose up -d` + `.env` with `POSTGRES_PASSWORD`)
6. For migration-touching changes: add/extend `claim_index_test`-style
   assertions + `EXPLAIN` A/B on 100k rows (the 1.19/1.20 precedent).
7. CI (`.github/workflows/ci.yml`): build, vet, gofmt, short tests,
   govulncheck (both modules), workflow analyzer, full Postgres `-race`
   suite.

Conventions: opt-in/negative-opt-out for default changes; release notes
file per version; parameterized SQL only; validate identifiers with regex
allowlists (never interpolate untrusted names into DDL).
