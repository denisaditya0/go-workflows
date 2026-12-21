# Design: single-statement heartbeats and probes

Status: design only (small, mechanical change; validate against the Postgres
suite).

## Problem

Two hot paths wrap one statement in an explicit transaction, and several read
paths open a transaction they never need.

| Path | Current | Why it can be one statement |
|---|---|---|
| `RecordActivityHeartbeat` (`activity_tasks.go:323`) | one `UPDATE` on the pool | already single; this is the shape to keep |
| `ExtendActivityTask` (`activity_tasks.go:284`) | `BeginTx` → `UPDATE` → `Commit` | one statement is atomic on its own |
| `ExtendWorkflowTask` (`workflow_tasks.go:779`) | `BeginTx` → `UPDATE` → `Commit` | same |
| `getWorkflowInstanceHistory` (`instances.go:296`) | `BeginTx` → one `SELECT` (join) → rollback | one statement |
| `terminal.go:18`, `diagnostics.go:91/179` | `BeginTx` → one `SELECT` → rollback | one statement |
| `GetStats` (`stats.go:19`) | `BeginTx` (READ COMMITTED) + 3 `SELECT`s | READ COMMITTED gives each statement its **own** snapshot, so the transaction provides no cross-statement consistency; it only costs a `BEGIN`/`COMMIT` |

Heartbeats run per in-flight task every ~25 s by default. With many concurrent
activities that is a steady `BEGIN; UPDATE; COMMIT` instead of one `UPDATE`, and
a connection held inside the wrapper for the whole exchange.

The read-only transactions do `defer tx.Rollback()`, so they are not leaks; they
are simply an extra round trip and a `COMMIT`-equivalent at the end of every
page/history/terminal/diagnostics read.

## Proposal

### 1. Heartbeat / extend: one statement

```go
res, err := pb.db.ExecContext(ctx,
    `UPDATE activities SET locked_until = $1
     WHERE activity_id = $2 AND worker = $3 AND locked_until IS NOT NULL`,
    until, task.ActivityID, pb.workerName)
```

Same for `instances` and for `RecordActivityHeartbeat` (unchanged). Keep the
`RowsAffected == 0 → ErrActivityLeaseLost` contract: a reclaimed lease is owned
by another worker, so the predicate (still `worker = $N`) refuses the write.

No schema change, no API change.

### 2. Reads: drop the wrapper

Replace `BeginTx … defer tx.Rollback()` with `pb.db.QueryContext` for reads that
are a single statement. The history/attributes join is already one statement, so
the rows are internally consistent without a transaction.

`GetStats`: either

- drop the transaction — under READ COMMITTED the three counts already come from
  three different snapshots, so behaviour is identical and the dashboard's own
  2 s cache is the real consistency budget; or
- if an atomic snapshot is genuinely wanted, use `REPEATABLE READ` and say so in
  the doc, accepting the cost.

Recommendation: drop it, and note the semantics in the method comment.

### 3. Leave the multi-statement writes alone

Claim (`getWorkflowTasksBatch`), `CompleteWorkflowTask`, `SignalWorkflow`,
`CreateWorkflowInstance` and migration helpers legitimately hold `FOR UPDATE`
locks or write several tables. They stay as they are.

## Risks

- **Lease renewal semantics** must not change. The predicate `worker = $N` is
  what makes an expired-and-reclaimed lease return zero rows; keep it and keep
  `locked_until IS NOT NULL` (a completed activity must not be extended).
- **Statistics drift** on `/api/stats`: already possible under READ COMMITTED;
  documented, not worsened.
- **Connection accounting**: fewer transactions means fewer pool checkouts held;
  `PoolConfigReporter` stats should show no regression.

## Test plan (Postgres suite)

1. Existing semantics tests must pass unchanged:
   `activity_heartbeat_test.go` (heartbeat renews; stale owner gets
   `ErrActivityLeaseLost`), `terminal_test.go`, `history_page_test.go`,
   `internal/backendtest/e2e_stats.go`.
2. Add: `ExtendActivityTask` / `ExtendWorkflowTask` succeed on a live lease,
   return zero-rows error after completion, and on an expired lease owned by
   another worker.
3. `GetStats` returns the same values before/after (existing e2e covers it); add
   a comment-level assertion only.
4. Optional: micro-benchmark against a local Postgres comparing heartbeat
   round trips (`BenchmarkHeartbeat`) before/after; expected one fewer statement
   per heartbeat.
