# Handoff — post v1.27.0 (created 2026-12-17)

Self-contained context for the next agent/session. Read this first; it
supersedes `handoff-1.20.0.md`. It captures the state after the 1.21–1.27
correctness/perf/security work, the residual gaps found by a fresh
security + performance + codebase audit, and the design detail for
workflow-controlled history rotation (ContinueAsNew).

Repo: `github.com/denisaditya0/go-workflows` — durable workflow library,
single PostgreSQL backend, Temporal/Cadence-inspired, code-first (no
no-code UI). See `AGENTS.md` for build/test/lint commands and durations.

---

## 1. Current state (verified 2026-12-17)

- HEAD `550aae1` "chore: clear lint findings across helpers and tests", plus
  the follow-up commits described in the next subsection.
- Tags through `v1.27.0` exist (annotated). Release notes convention: one
  `docs/release-notes/vX.Y.Z.md` per release — keep it.
- Schema is **6 domain tables** (`instances`, `pending_events`, `history`,
  `activities`, `attributes`, `schedules`) + `schema_migrations` (added by
  golang-migrate). Migrations `000001`–`000016`, embedded, auto-applied by
  default (`ApplyMigrations: true`).
- Full release history: `docs/release-notes/`.

### Delivered after this handoff (do NOT redo)

- **P0 #4 cache eviction mid-task — DONE.** `executor.AcquiringCache`
  (`workflow/executor/cache.go`) + refcounted `cacheEntry` with deferred
  `Close` (`workflow/executor/cache/cache.go`). The worker pins an executor
  with `Acquire` for the duration of `ExecuteTask`
  (`internal/workerengine/workflow.go`). Tests:
  `workflow/executor/cache/cache_eviction_test.go` (explicit, TTL, capacity,
  replace, reuse) and `internal/workerengine/workflow_cache_test.go`
  (real LRU cache expires mid-task; verified the test fails without the pin).
- **P0 #3 activity schedule-to-close as a workflow-side timer — DONE.**
  Production engine schedules a timer (synthetic negative timer ID derived
  from the attempt's schedule event ID, so recorded histories replay
  unchanged); on fire the in-flight attempt is abandoned
  (`ScheduleActivityCommand.Abandon`), late completion/failure events are
  ignored deterministically, and the retry group is canceled. Tester keeps
  the deadline path via `workflowengine.WithoutActivityTimeoutTimers()`.
  Tests: `internal/workflowengine/activity_timeout_test.go`.
- **P0 #2 partial.** Pending-signal decode no longer panics: the first decode
  error is recorded on `WfState` and surfaced as a task error from the
  executor (`continueWorkflow`); offending signals are skipped. The
  pending-signal count/byte caps and the claim `LIMIT` are still open.
- Tooling/docs also delivered: `make notes` + `scripts/releasenotes` +
  `docs/release-notes/TEMPLATE.md` and a release-notes backfill;
  `samples/demo` (dashboard + diag on one port); `GetBackend` split into
  `GetBackend`/`NewBackend`.
- Also delivered: dashboard state-change hardening (same-origin check,
  `ActionGuard` hook, `application/json` requirement, trailing-data rejection,
  one-time no-auth warning) and the scheduler catch-up fast-forward (O(1)
  interval skipping, next cron occurrence after now, 1ms interval floor).
- **P0 #1 poll backoff vs. time-based wakeups — DONE.** Idle backoff stays (it
  is what keeps an idle worker cheap), but a poll that found nothing now sleeps
  at most until work can appear: the claim returns the next due time
  (`backend.TaskClaim.NextDue`, computed on the empty path by
  `ClaimWorkflowTasks`/`ClaimActivityTasks`) for future timers, retry sleeps and
  expiring leases, and a rate-limited queue wakes at its next token
  (`rateLimiter.nextTokenWait`). Migration `000017` makes the notify trigger
  fire only when the inserted row is claimable immediately, so future timers no
  longer cause useless wake-ups. Tests: `internal/workerengine/wakeup_test.go`,
  `claim_test.go`, `TestRateLimiter_NextTokenWait`.
- The idle decision now has one owner (`internal/workerengine/wakeup.go`):
  `awaitIdle` = min(rescan budget, due deadline, token deadline) + notification
  wake. See `docs/design-wakeup.md` for the model and the comparison with
  Temporal/Cadence, River, Oban and Asynq.
- **P0 #16 poll failures and reconnects — DONE.** A failed poll now grows the
  rescan budget like an idle poll (a database outage backs off instead of
  retrying every poller at the base interval), and the LISTEN loop wakes every
  poller after a reconnect so notifications missed while disconnected are not
  waited out.
- **P0 #2 pending signals — DONE.** `backend.Options.MaxPendingSignalsPerInstance`
  (10k) and `MaxPendingSignalBytes` (32 MiB) reject further signals with
  `backend.ErrTooManyPendingSignals`; the check runs under the instance row lock
  `SignalWorkflow` already takes, so concurrent senders serialize. Claims cap a
  task at `MaxPendingEventsPerTask` (1k) events per instance with a window
  function; the remainder stays pending for the next task. Signal names are
  validated (`core.ValidateSignalName`, 128 chars). DB tests:
  `backend/postgres/pending_signals_test.go`.
- **P0 #20 `GetStats` — DONE.** The pending-workflow count now uses `EXISTS`
  instead of joining `pending_events`, so one instance with several visible
  events (a signal burst, timer plus signal) is one claimable task, not one per
  event. Test: `backend/postgres/stats_test.go`.
- **P1 #17/#18 shutdown and panics — DONE.** `WaitForCompletion` cancels
  in-flight tasks at `DrainTimeout`, gives them a bounded grace (<=5s), then
  returns with an abandonment warning instead of blocking forever. A panic in
  task processing (workflow/activity code, middleware, backend) is recovered at
  the dispatcher boundary, logged with its stack, counted as
  `workflows.worker.task.panic`, and the task is left for the lease/retry path;
  the worker keeps running. Tests: `internal/workerengine/robustness_test.go`.
- **P1 #9 stack traces — DONE (new failures).** Panic messages no longer embed
  `debug.Stack()`; workflow and activity failures log the trace at the failure
  boundary and clear `Stacktrace` before persisting, so new history, promoted
  columns and API responses carry no paths. Rows written by older versions may
  still contain traces (legacy data is not rewritten).
- **P1 #13 read-side decode bound — DONE.** `history.CheckAttributeSize` rejects
  attribute/promoted blobs over 8 MiB before `json.Unmarshal`, applied in
  `DeserializeAttributes` and the postgres promoted-input/error decode paths.
- **P1 #11 migrations — DONE.** `backend.Options.MigrationTimeout` (default 5m,
  `WithMigrationTimeout`) bounds schema creation and the migration run; the
  temporary `sql.DB` is deferred-closed on every path, and `CREATE SCHEMA` uses
  the bounded context instead of `context.Background()`. golang-migrate's `Up`
  has no context, so it runs in the background and startup stops waiting at the
  deadline (the dsn-owned handle is closed, which aborts the run).
- **#5 abandoned activity attempts — DONE (observability only).** When a
  deadline or cancellation returns while the activity goroutine is still running,
  the executor logs a warning and increments
  `workflows.activity.task.abandoned` (tags: activity name). No quarantine:
  retries remain the mechanism.
- **P1 #12 supply chain — DONE.** CI declares `permissions: contents: read`,
  actions are pinned by commit (`checkout` v7.0.1, `setup-go` v7.1.0),
  `govulncheck` is pinned to `v1.11.0`, and the Postgres image is pinned by
  digest in both CI and `docker-compose.yml`. The diagnostics UI's CDN assets
  carry SRI hashes and the mux sends a CSP (`default-src 'none'` plus the pinned
  jsdelivr origin, `frame-ancestors 'none'`); the dashboard sets a no-content CSP
  and `Referrer-Policy`. Action upgrades now require updating the pinned SHA.
- **#22 small items — partially DONE.** Runtime queue control (pause/resume,
  activity rate limits) rejects queues the worker does not poll, so the
  pause/rate-limit maps cannot grow on arbitrary valid names; the dashboard maps
  it to 400. Worker constructors pick the polling default from
  `backend.TaskNotificationStatus` instead of calling `TaskReady()`, which
  registered two throwaway notification subscriptions per worker.
- **#22 remaining small items — DONE.** A failed `Worker.Start` now cancels the
  shared run context so already-started workers (pollers, cache-eviction
  goroutine) stop, and the workflow worker starts cache eviction only after queue
  preparation succeeds. The diag tree skips nil events and undecodable
  attributes and errors instead of nil-dereferencing (missing instance
  references). The scheduler bounds its parsed-cron and timezone caches (256
  entries, rebuilt on miss). The chain hook applies backpressure instead of
  dropping hand-offs when its queue is full (waiting until a worker frees space
  or the event context ends). `WithPostgresOptions` now runs after the default
  and typed pool settings, so a hook that calls `SetMaxOpenConns` is no longer
  overwritten.
- **#15 `_system_` starvation — addressed.** All four claim paths (workflow and
  activity, single and batch) order by `(queue = '_system_') DESC, id`, so
  internal work is claimed ahead of a user-queue backlog; single claims in
  particular had no `ORDER BY` at all. DB tests:
  `backend/postgres/claim_priority_test.go`. Per-queue fairness among user
  queues (weighted quotas) is still open and wants `EXPLAIN` on a real backlog.
- **#22 pagination and retention — done.** The instance list pages over
  `(created_at DESC, instance_id DESC, execution_id DESC)` (migration `000019`,
  replacing the two-column index) for deterministic ties across
  ContinueAsNew; `diag.InstanceCursorPager` carries `created_at` in the cursor,
  so the dashboard (`next.created_at` / `after_created_at`) can page past a
  deleted cursor row — DB test in `backend/postgres/instance_cursor_test.go`.
  The retention sweep orders by `completed_at, id` and migration `000018` adds
  the matching partial index; DB test in `migration_index_test.go`.
- **#14 replay cost — design only.** `docs/design-replay-cost.md`: replay is
  inherent (coroutine stacks cannot be snapshotted; Temporal uses sticky
  execution the same way); the lever is pinning an executor until its next due
  task, reusing the claim's due-time hint, with a bounded pin window.
  Implementation needs benchmarks and a new cache TTL-refresh API.
- **#19 heartbeat / read path — DONE.** `ExtendActivityTask` /
  `ExtendWorkflowTask` are single `UPDATE`s (no `BEGIN`/`COMMIT`);
  `RecordActivityHeartbeat` was already one statement; single-statement reads
  (history page, terminal event, instance list/detail, `GetStats`) no longer open
  transactions. `GetStats`' READ COMMITTED transaction never provided
  cross-statement consistency anyway; its 2s cache is the budget. Promoted-column
  helpers accept `*sql.DB` or `*sql.Tx` via a small interface.
- **#21 command pruning — DONE.** Resolved commands are removed (ordered slice
  with nil holes + eager compaction) once their resolving event is consumed;
  abandoned activity attempts keep only a bounded FIFO tombstone
  (`maxAbandonedCommands = 4096`) so late completions stay deterministic. Tests:
  `internal/workflowstate/workflowstate_test.go` plus updated executor
  timeout/sub-workflow expectations.
- **#14 replay cost — DONE (pinning).** After an active workflow task commits,
  the worker asks the backend when the instance's next task is due
  (`backend.WorkflowTaskDueForInstance`, a single indexed lookup) and extends the
  cached executor's TTL to that time (+10s delivery margin), bounded by the new
  `WorkflowExecutorCachePinWindow` (default 1h, negative disables). Capacity
  eviction still wins and replay remains the fallback; snapshots stay rejected
  (coroutine stacks cannot be serialized). Tests: cache `PinUntil`, worker pin
  paths (due, window cap, no-ops), and a DB test for the per-instance hint.
- Still open: #15 per-queue weighted claiming for user queues (needs `EXPLAIN`
  on a real backlog).
- Skipped deliberately: #6 (sslmode) and #10 (MaxHistoryBytes default).

### What shipped 1.21–1.27 (do NOT redo)

| Release | Type | Content | Commit |
|---|---|---|---|
| 1.21.0 | cleanup | Dead-code removal (no schema change) | `15eb112` |
| 1.22.0 | feature | Activity `StartToClose` + `ScheduleToClose` timeouts; retries stop on ctx cancel | `7c332e1` |
| 1.23.0 | feature | Activity heartbeats (`activity.Heartbeat`, `ErrLeaseLost`, migration `000016`) | `2341cd1` |
| 1.24.0 | feature | Per-queue activity rate limits (token bucket, claim-time gate) | `e48780f` |
| 1.25.0 | feature | `ScheduleToStartTimeout` (completes the triad); `ActivityTask.ScheduledAt` | `fc12b9e` |
| 1.26.0 | reliability | `QueryTimeout`/`qctx` bounds every DB op (default 30s); `TaskTimeout` bounds a task | `697709e`, `71cf73a` |
| 1.27.0 | correctness | Admission controls (pause/resume/rate-limit at runtime + dashboard routes); stuck-task detection + replacement slots; pool-budget warning; lease fencing; signal order/unbounded; heartbeat-throttle fix; cache eviction on failed task; canceled-attempt fixes | `2b273ab`, `f7fd595`, `2b0770e`, `cc313a1` |

### Already done earlier — do NOT redo

Secure defaults (concurrency cap 100, payload 1 MiB, `sslmode=prefer`),
govulncheck CI, sample DDL-injection fix, diag auth hooks, Actions v7,
credentials out of repo, conn-pool options, ILIKE escaping, instance/queue
validation, SKIP LOCKED + leases + batch CTE claims + keyset pagination +
promoted columns, quarantine (default `MaxWorkflowTaskAttempts=10`),
fan-out notifications, idle poll backoff, stats index, retention worker.

---

## 2. Open work — prioritized

Findings below are from a fresh audit (2026-12-17) and were verified by
reading the code unless marked "needs check". They are **not** yet
addressed.

### P0 — regressions / interactions with recent fixes

1. **Adaptive poll backoff defeats time-based wakeups** (HIGH).
   `internal/workerengine/worker.go:244-354,396-439`;
   `ratelimit.go:190-200`; `internal/command/schedule_timer.go:53-64`;
   `backend/postgres/notify.go:103-109`.
   - The poller only resets `currentInterval` on a *received task*. Empty
     poll always backs off.
   - Timers: `pg_notify` fires on pending-event *insert* (while
     `visible_at` is future) and never when it becomes visible. With
     notifications the cap is 30s, so timers fire up to ~30s late.
   - Rate-limited queues: empty token bucket → 50ms wait → `nil,nil` →
     backoff; a 10/s queue can collapse to one poll / 30s.
   - Expired leases emit no notify at all.
   - Mitigation: poller "next due" hint = min(next `visible_at`, next
     token, earliest lease expiry); conditional notify trigger
     (`visible_at IS NULL OR visible_at <= now()`); throttle = wait until
     token, not "empty poll".

2. **Signal handling unbounded + replay still panics** (HIGH).
   `internal/workflowstate/signalchannels.go:34-36,56-62`;
   `backend/postgres/workflow_tasks.go:177-215,443-481`.
   - `SignalWorkflow` has no count/byte cap; claim queries fetch **all**
     visible pending events with no `LIMIT`; `pendingSignals` is unbounded.
   - `GetSignalChannel` still `panic(err)` at `:60-62` when a *pending*
     signal fails to decode — contradicts the v1.27 note ("returns an
     error instead of panicking"). Only the *new arrival* path (`:42-51`)
     returns errors.
   - Mitigation: per-instance pending-event count/byte cap; limit pending
     events per claim; bound signal-name length; replace `panic` with a
     deterministic error.

3. **Activity timeouts are deadlines, not timers** (HIGH, partly by
   design — see v1.22.0 design note). `workflow/activity.go:50-114`.
   - No timer is scheduled; `WithRetries` blocks on `f.Get(ctx)`. If no
     worker picks up the activity or a result never arrives, the future
     stays pending past `ScheduleToStart`/`ScheduleToClose`.
   - The v1.22 decision (deadline carried through attempts, not a timer)
     was deliberate for tester determinism. The residual risk is a
     never-returning attempt. Consider a workflow-side timer race for
     `ScheduleToClose` only, keeping the tester path deadline-based.

4. **Cache eviction closes executors that may be mid-task** (HIGH).
   `workflow/executor/cache/cache.go:27-30`;
   `internal/workerengine/workflow.go:316-349`; TTL 10s / cap 128
   (`workflow/options.go:297-299`).
   - `OnEviction` unconditionally `Close()`s → coroutine `Goexit()`, and
     can run while another goroutine is inside `ExecuteTask`.
   - Mitigation: refcount/pin executors while checked out; lazy close
     after last release.

5. **Activity goroutine outlives its timeout** (MEDIUM — downgraded, see
   §3 of the conversation). `internal/activityengine/executor.go:136-168`.
   - On timeout/lease loss the engine returns but the activity goroutine
     keeps running if it ignores `ctx` → leaked goroutine + duplicate
     side effects when the lease is reclaimed.
   - **Do NOT add workflow-style quarantine** — activities are simpler and
     retries are the designed mechanism. Mitigate with docs + a
     count/log/metric of abandoned attempts, optionally a
     `task_rescue_count`-style warning threshold (no schema needed).

### P1 — security

6. **`sslmode` default `prefer`** (`backend/postgres/options.go:203-212`;
   `internal/pgenv/pgenv.go:82`) — silent downgrade, no cert verification.
   Flagged in both prior handoffs, never done. Consider `require` +
   explicit insecure opt-out, and `verify-full` guidance.

7. **Dashboard fail-open + no CSRF** (`dashboard/dashboard.go:82-107,
   112-118`; `dashboard/options.go:90-91`). Unlike `diag`/`diag/templ`
   it emits no no-auth warning, and the v1.27 queue-control
   POST/PUT/DELETE routes have no `Origin`/`Referer` check and no
   `ActionGuard` (which `diag/templ/mux.go:360-373` has). Also enforce
   `Content-Type: application/json` and reject trailing JSON
   (`dashboard.go:171-188`).

8. **Scheduler catch-up can hang the process** (`scheduler/runtime.go:
   268-303`; `dashboard/schedules.go:168-194`). `for !next.After(now)`
   with `interval:1ns` or a far-past `StartAt` runs ~10²⁵ iterations in
   one tick goroutine. Reachable via `POST /api/schedules`. Enforce a
   minimum interval, bound past `StartAt`, make fast-forward O(1).

9. **Stack traces exposed** (`internal/workflowengine/workflow.go:47-52`;
   `internal/workflowerrors/error.go`; `dashboard/instances.go:125-132`).
   `debug.Stack()` is persisted in the failure message and rendered raw.
   Keep traces in logs / behind an opt-in; redact in API responses.

10. **`MaxHistoryBytes` defaults to 0** (`backend/options.go:53-55,
    102-121`) — only event count (10k) is bounded; a history can be tens
    of GB and `history_limit=5000` returns it all in one response. Enable
    a sane default; truncate payloads in list/history endpoints.

11. **Migration path bypasses `qctx`, leaks handles** (`postgres.go:
    208-266`) — `context.Background()` for `CREATE SCHEMA`, `m.Up()` has
    no deadline, temp `sql.DB` not closed on `WithInstance`/`iofs`/
    `NewWithInstance` errors. Add `MigrationTimeout` + `defer` cleanup.

12. **Supply chain** — `govulncheck@latest` unpinned, `actions/*@v7` not
    SHA-pinned, no `permissions:` block (`ci.yml`); `postgres:16` floating
    tag; `diag/templ` CDN assets without SRI and no CSP
    (`layout.html:7,23`). `pgenv.DSN` uses `fmt.Sprintf("... password=%s
    ...")` — spaces in a password can inject libpq options
    (`pgenv.go:82`).

13. **Read-side decode has no pre-allocation size check**
    (`backend/history/serialization.go:35-88`;
    `instances.go:454-473,623-640`) — raw `json.Unmarshal` on attribute/
    promoted blobs; defense-in-depth for legacy/out-of-band rows.

### P1/P2 — performance & production reliability

14. **O(history²) replay on cache miss** (`executor.go:226-289`;
    `instances.go:269-355` with `limit=0`) — a workflow idle >10s loses
    its executor and re-reads/replays the whole history on every task.
    Add incremental paging/snapshots, pin hot executors, recommend
    ContinueAsNew for long histories.

15. **Head-of-line blocking / `_system_` starvation** (`worker.go:264-288`;
    claim `ORDER BY i.id/a.id LIMIT`) — one backlogged queue fills all
    global slots. Single-claim paths omit `ORDER BY`. Per-queue quotas or
    weighted claiming; dedicate a worker for `_system_`.

16. **No error backoff on poll failures; listener reconnect doesn't wake
    pollers** (`worker.go:290-296,341-354`; `notify.go:52-111`) — DB
    outage → every poller hammers + logs at 200ms; reconnect doesn't
    `notifyReady()`. Add consecutive-error exponential backoff + jitter,
    reset on success, fan out on reconnect.

17. **`DrainTimeout` doesn't bound shutdown** (`worker.go:201-228`) —
    blocks forever on `<-dispatcherDone`. Return at the deadline with an
    abandonment warning.

18. **Panics crash the worker process** (`worker.go:442-481` no recover;
    `middleware.go:225-247`; `coroutine.go:204-209`; `command.go:84-90`).
    Add `recover()` around per-task and middleware execution; keep the
    process alive.

19. **N+1 + unnecessary transactions** — heartbeat `BeginTx`+`UPDATE`+
    `Commit` (`workflow_tasks.go:762-791`,
    `activity_tasks.go:284-317`); read-only tx never committed
    (`instances.go:282-355`, `terminal.go`, `diagnostics.go`);
    `CompleteWorkflowTask` holds the row lock across N inserts/deletes;
    `BatchSize` defaults to 1 (`worker/options.go:295`) so the CTE batch
    path is unused. Batch inserts/deletes, drop tx from single reads.

20. **`GetStats` wrong under multiple pending events + no Prometheus**
    (`stats.go:44-58,80-83`) — joins `instances`→`pending_events` and
    `COUNT(*)` without `DISTINCT`, so N signals = N pending tasks; sticky/
    in-flight counted as pending. No metrics for queue depth, stuck
    replacements, lease loss, poll errors, pool saturation. Fix with
    `EXISTS`; add an opt-in Prometheus exporter (still zero hits for
    "prometheus").

21. **Unbounded in-memory growth** — `commands`/`commandIndex` never
    prune Done commands (`workflowstate.go:57-59,131-142`); scheduler
    `crons`/`locs` never evict (`runtime.go:306-335`); executor cache has
    a count cap but no byte cap.

22. **Smaller items** — notification subscriber list never shrinks
    (`notify.go:28-37`; `worker.go:172,244` creates throwaway subs);
    partial `Worker.Start` failure leaks already-started workers +
    cache-eviction goroutine (`worker.go:273-283`;
    `workflow.go:69-76`); tree nil-deref panics (`diag/tree.go:48-62,
    124-136,222`); keyset pagination loses pages when the cursor row is
    deleted or IDs repeat across ContinueAsNew (`diagnostics.go:108-117,
    147-152`); `WithPostgresOptions` pool settings overwritten by
    defaults (`postgres.go:86-90`; `options.go:166-178`); retention
    `ORDER BY id` vs leading `completed_at` index
    (`instances.go:150-155`); chain hook drops hand-offs
    (`chain/hook.go:159-185`); queue-control routes accept any valid
    queue name → unbounded `paused`/`bucket` map growth
    (`worker.go:382-456`; `dashboard/queues.go:39-45`).

---

## 3. ContinueAsNew / history rotation — design detail

### How it works today (verified)

- `workflow.ContinueAsNew(ctx, args...)` (`workflow/continueasnew.go:8-19`)
  returns a sentinel error; the executor catches it in `workflowRestarted`
  (`internal/workflowengine/executor.go:734-740`) and turns it into a
  `ContinueAsNewCommand`.
- `ContinueAsNewCommand.Execute` (`internal/command/continueasnew.go:42-84`)
  creates a **new `execution_id` (UUID)** under the **same `instance_id`**,
  appends `WorkflowExecutionContinuedAsNew` to the old execution, and emits
  `WorkflowExecutionStarted` for the new one. A continued sub-workflow stays
  a sub-workflow of the same parent (`:46-53`).
- `previous_execution_id` (migration `000005`) is the durable backward
  pointer on the new row (distinct from `parent_*`).
- In `CompleteWorkflowTask` (`backend/postgres/workflow_tasks.go:709-746`)
  the new execution is created via `createInstance` (same instance id ⇒
  sets `previous_execution_id`), and the start event's inputs are stripped
  from the blob (`stripStartInputs`) because they live in `instances.input`.
- Cleanup: `RemoveContinuedAsNewInstances` (default **false**) deletes the
  old execution row + history + attributes in the same tx (`:749-753`).
  Without it, every execution is retained and lineage is forward-walkable
  until retention.

### Rows written per ContinueAsNew

- `instances`: +1 row (same `instance_id`, new `execution_id`, new
  `previous_execution_id`).
- `pending_events`: +1 (`WorkflowExecutionStarted`) for the new execution.
- `attributes`: +1 (start event; inputs stripped from the blob).
- `history`/`attributes`: +1 (`WorkflowExecutionContinuedAsNew`) on the old
  execution.
- Old row/history/attributes deleted iff `RemoveContinuedAsNewInstances`.

There is **no in-place column split**. The "single row per instance" state
only exists when cleanup deletes the predecessor; otherwise it is N rows
per instance (one per execution).

### Workflow-controlled rotation (works today)

`workflow.InstanceExecutionDetails(ctx).HistoryLength`
(`workflow/instance.go:14-26`) is readable inside workflow code and resets
on ContinueAsNew. `workflow.ScheduleTimer(ctx, delay, opts...)`
(`workflow/timer.go:40`) schedules a deterministic timer; `workflow.Select`
(`workflow/select.go`) races it against signal channels.

```go
func Monthly(ctx workflow.Context, state State) error {
    signals := workflow.NewSignalChannel[Event](ctx, "events")

    now := workflow.Now(ctx) // deterministic / replay-safe
    boundary := time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
    deadline := workflow.ScheduleTimer(ctx, boundary.Sub(now),
        workflow.WithTimerName("month-end"))

    for {
        fired := false
        workflow.Select(ctx,
            workflow.Await(deadline, func(ctx workflow.Context, f workflow.Future[any]) {
                _, err := f.Get(ctx)
                fired = err == nil
            }),
            workflow.Receive(signals, func(ctx workflow.Context, e Event, ok bool) {
                if ok { state.Apply(e) }
            }),
        )
        if fired {
            if err := workflow.ExecuteActivity(ctx,
                workflow.ActivityOptions{}, Flush, state).Get(ctx, nil); err != nil {
                return err
            }
            return workflow.ContinueAsNew(ctx, state)
        }
    }
}
```

Length-based split is the same shape with
`InstanceExecutionDetails(ctx).HistoryLength > N`.

### Known gaps for rotation

1. **No signal/timer carry-over.** `ContinueAsNewCommand` emits only the
   new start event (`:69-83`). A signal arriving at the boundary can be
   stranded in the old execution's `pending_events` after it goes terminal.
2. **Timers can be late** because of P0 #1 (up to ~30s with notifications).
3. **State handoff is manual** — everything must be passed as args; there
   is no carried-over state bag.
4. **`MaxHistorySize` fails instead of splits** (`executor.go:155-156`);
   `MaxHistoryBytes` defaults 0. A workflow that forgets to split is
   failed, not rotated.
5. **Cleanup is global** (`RemoveContinuedAsNewInstances` boolean), not
   per-workflow.

### Proposed elevation (keeps 6 tables)

- `workflow.NextMonth(ctx, loc)` (and `NextBoundary(ctx, period, loc)`) —
  deterministic boundary helper handling TZ/DST.
- `workflow.ContinueAsNew(ctx, args, workflow.WithCarrySignals(true))` —
  migrate pending signals/timers to the new execution (closes gap 1; hook
  in `ContinueAsNewCommand.Execute` / `CompleteWorkflowTask`).
- Optional `workflow.Rotate(ctx, at, state, opts)` convenience owning the
  `Select` loop.
- Optional per-workflow cleanup policy instead of the global boolean.
- Keep rotation **workflow-driven** — "month" is a business concept the
  engine should not hard-code; the engine only makes the split atomic and
  carries pending signals.

---

## 4. Deliberately decided — do NOT reopen without a new reason

| Decision | Commit / doc | Rationale on record |
|---|---|---|
| No tracing/OTel | `dd3d91f` | Removed end-to-end intentionally; revisit only as a middleware recipe. |
| No durable chaining | `9038b17` | In-process best-effort hooks; durability → subworkflows (`docs/chains.md`). |
| No versioning/GetVersion | `docs/source/includes/_faq.md` | Side-by-side deploys + queue routing. |
| Single worker mode | `35ed2b6` / `4b459c5` | Dead end, pruned. |
| Quarantine opt-in | `docs/decisions.md` §quarantine | `MaxWorkflowTaskAttempts` default 10 since v1.17.3. |
| Activity timeouts use deadlines, not timers | `docs/release-notes/v1.22.0.md` | Tester mock-clock determinism; no dangling timers. Revisit only for the never-returns case. |
| No workflow-style activity quarantine | this handoff | Activities are simpler; retries are the mechanism. Docs/metrics only. |

---

## 5. Validation before any release

Per `AGENTS.md` (durations typical):

1. `go build -v ./...` (~40 s)
2. `go test -short -timeout 120s -race -count 1 ./...` (~45 s)
3. `make lint` (~12 s) — needs the custom analyzer plugin
4. `make fmt`
5. `samples/simple` → "Workflow finished. Result: 59" (needs
   `docker compose up -d` + `.env` with `POSTGRES_PASSWORD`)
6. Full Postgres `-race` suite for backend/executor changes
7. CI (`.github/workflows/ci.yml`): build, vet, gofmt, short tests,
   govulncheck, analyzer, full Postgres `-race`

Conventions: opt-in/negative-opt-out for default changes; release-notes
file per version; parameterized SQL only; validate identifiers with regex
allowlists (never interpolate untrusted names into DDL).

---

## 6. Suggested release split

- **1.28.0 (correctness, no schema):** P0 1–4; dashboard CSRF/fail-close;
  scheduler catch-up cap; `GetStats` `EXISTS` fix; pending-signal `panic`
  fix. These can take production down or hang workflows.
- **1.29.0 (feature/perf):** opt-in Prometheus exporter; `MaxHistoryBytes`
  default; history paging/snapshots; per-queue quotas; rotation helpers
  (`NextMonth`, `WithCarrySignals`). Activity rescue counter only as a
  warning, no quarantine.
- **Security pass (either release):** `sslmode` decision, migration
  timeout, supply-chain pinning, error redaction.

Keep 1.28.0 at 6 tables. Add tables only for data with a genuinely
different lifecycle (audit/outbox); keep counters as columns.
