# Wake-up design: one idle decision

Status: phases 1 and 2 implemented (`internal/workerengine/wakeup.go`,
`backend/claim.go`); phase 3 is optional and not planned.

## 1. The question we keep answering four times

Every worker poll loop has exactly one question: *when should I ask the database
for work again?* Today four mechanisms answer parts of it:

| Mechanism | Where | Answers |
|---|---|---|
| `pg_notify` trigger + LISTEN fan-out | migration `000011`/`000017`, `backend/postgres/notify.go` | "work is claimable right now" |
| next-due hint | `backend/postgres/due.go` | "work becomes claimable at T" |
| rate-limit token wait | `internal/workerengine/ratelimit.go` | "a throttled queue can start at T" |
| adaptive backoff | `internal/workerengine/worker.go` | "how often to rescan when nothing is known" |

Individually each is correct. Together they are hard to reason about: three of
them are timers, all of them are advisory, and only one of them (backoff) may
*lengthen* the wait. That is the mess. The fix is not to delete any of them; it
is to give them one owner and one decision table.

## 2. How the reference implementations do it

### Temporal / Cadence

They solve this **server-side**, not in the poller:

- Pollers only long-poll (`PollWorkflowTaskQueue`, ~60s). An empty poll is just
  a held request that eventually returns empty; the poller has no adaptive
  backoff of its own.
- The matching service owns the task queues. A writer that does not own a queue
  forwards the task to the owner over RPC, so cross-node wake-up is a *push*,
  not a database notification.
- Empty-queue protection lives in the matching reader (a per-task-queue backoff
  timer), because that is the only place with a global view.
- Timers are a first-class **timer queue**: history persists tasks with a
  visibility timestamp, a timer processor loads the due ones into an in-memory
  ordered queue, and a goroutine fires them at their due time. Nobody relies on
  a poller guessing when a timer might be due.

What to steal: *one owner of the wake-up decision*. What not to copy: a
matching service and RPC-forwarding mesh; we have one Postgres and no
ownership partitioning.

### River (Go + Postgres)

The closest match to our constraints:

- One polling loop with `FetchCooldown` (avoid hammering) and
  `FetchPollInterval` (default ~1s when idle). Scheduled jobs are ordinary rows;
  the claim query skips them until `scheduled_at <= now()`.
- Notifications (LISTEN/NOTIFY) are an optional latency optimisation on top,
  never a correctness dependency.
- No "next due" hint: a future row simply waits for the next ~1s scan. That is
  cheap because the scan is an indexed range on `(queue, state, scheduled_at)`.

What to steal: notifications as pure optimisation, and a *rescan budget* as the
fallback. What we do differently: our backoff cap is 30s with notifications,
which is exactly why we needed the due hint; River keeps the interval short
instead.

### Oban (Elixir + Postgres)

- A producer/stager loop polls on `poll_interval` and is also poked by
  `pg_notify` on inserts that are immediately available.
- Notifies on *available* work only, and lets the interval handle future work.

Same shape as River: notify = fast path, interval = budget.

### Asynq (Go + Redis)

No polling at all for ready work: workers block on the queue (`BRPOP`), so the
transport blocks until a task exists. Delayed tasks live in a sorted set; a
forwarder moves them to the ready list when due, woken locally when a delayed
task is enqueued and capped by a check interval.

What to steal: the mental model of **ready now (blocking wait) vs. ready at
(local timer)**. We cannot block in Postgres, so LISTEN/NOTIFY is our blocking
wait and the due time is our timer.

### The common pattern

Every mature system separates the same two things and never conflates them:

1. **Ready now** — a push/blocking primitive (long-poll, RPC forward, blocking
   pop, NOTIFY). Never polled tightly.
2. **Ready at** — a durable or locally maintained due time (timer queue,
   sorted set, indexed `scheduled_at` + short scan). Never backed off past.

Adaptive backoff is neither. It is only the **budget for "we know nothing"**,
and in every reference implementation that budget is small (0.1-1s) because the
due time is known or cheap to scan.

## 3. Proposed model for this repo

One function owns the decision:

```
sleep = min(rescan budget, due deadline, rate-token deadline)   // floored at 10ms
wake  = notify signal || sleep elapsed
```

- **Signals** shorten the wait: NOTIFY ("ready now"), and the timer expiring.
- **Deadlines** are the backend's next-due time and the local token refill.
- **Budget** is the adaptive rescan interval (`PollingInterval` ..
  `MaxPollingInterval`). It is the *maximum* staleness we are willing to accept
  when no deadline is known, and it grows only on empty polls.
- A failed poll never shortens the wait and grows the budget like an empty poll:
  a database outage must not turn into a hot loop.
- The poller no longer implements any of this; it asks `awaitIdle` and either
  polls again (signal/timer) or resets its budget.

Phase 1 (implemented) lives in `internal/pollwait`:
`Waiter.NextBudget`, `Waiter.Wait`, `Waiter.Await`. The worker implements
`wakeup.go` as a thin adapter (due hint + rate-limit token) and `worker.go` keeps
only the claim/dispatch loop. The schedule loop uses the same waiter.

### Phase 2 (implemented): the claim carries the hint

The hint used to be its own query (`due.go`), issued after an empty claim. Now
the claim returns both:

```go
type TaskClaim[T any] struct {
    Tasks   []*T
    NextDue time.Time // zero: nothing scheduled
}
```

`postgres.ClaimWorkflowTasks` / `ClaimActivityTasks` claim and, only when the
claim came back empty, compute `NextDue` with the query that already shares the
claim's predicate. `backend.WorkflowTaskDueReporter` /
`ActivityTaskDueReporter` are gone; `internal/workerengine` remembers the
`NextDue` from the last claim and feeds it to `awaitIdle`. A backend without the
optional claim path still works: it returns no hint and the rescan budget takes
over.

The remaining cost is one extra query on the empty path when something is
scheduled in the future. That is the price of not deriving the hint twice, and
it is index-backed by `idx_pending_events_inid_exid_visible_at_schedule_event_id`
/ `idx_activities_locked_until_queue`.

### Phase 2b (implemented): the schedule loop gets the same hint

The schedule engine used a fixed ticker. It now asks
`backend.ScheduleDueReporter.NextScheduleDue`, which returns the earliest of:

- the next `next_run_at` among enabled schedules that are not currently leased,
  and
- the earliest `locked_until` lease expiry, so a crashed fire is retried promptly.

The Postgres query is one indexed `MIN` over `schedules`. The loop passes the
hint to the same `pollwait.Waiter` with `DueCanExtend: true`: it sleeps until the
next fire when one is visible, capped at one hour as a safety net, and falls back
to `PollInterval` when the store cannot report. Schedule writes (create, update,
delete/trigger) signal the work-ready channel, so a schedule added now is fired
now rather than at the next tick.

### Phase 3 (only if scale demands): a dispatcher

If many workers each scanning for the next due time becomes measurable, adopt
Temporal's timer-queue idea in miniature: a single process (or leader) moves
rows from "due" to "ready" and notifies, so workers never query the future at
all. Not needed while one query per idle rescan (tens of seconds apart) is
cheap.

## 4. Deliberately not doing

- A matching service / ownership mesh: single Postgres, no queue ownership.
- `pg_cron` or a trigger that fires at `visible_at`: triggers cannot fire in
  the future; a local timer is the correct primitive.
- Removing the rescan budget: notifications are best-effort (LISTEN reconnect,
  dropped signal), and the budget is the guarantee that a missed signal is
  eventually noticed.

## 5. Invariants to keep

1. A missed notification delays work by at most `MaxPollingInterval`.
2. A known due time is never delayed by more than the 10ms floor.
3. Empty polls grow the budget; a found task or a signal resets it.
4. A failed poll grows the budget like an empty poll and never shortens the wait.
5. All hint/token queries are advisory: a wrong hint costs one extra poll, never
   correctness.
