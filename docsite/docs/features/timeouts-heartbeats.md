---
title: Timeouts & Heartbeats
description: Bound activity duration with timeouts and report progress with heartbeats
---

# Timeouts & Heartbeats

## Activity timeouts

Two opt-in timeouts bound how long an activity may run. Both default to zero (disabled) and compose with `RetryOptions`:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.ActivityOptions{
	RetryOptions:           workflow.DefaultRetryOptions,
	StartToCloseTimeout:    5 * time.Minute,  // per attempt
	ScheduleToCloseTimeout: 30 * time.Minute, // all attempts + backoff
}, Activity1, 35, 12).Get(ctx)
```

### `StartToCloseTimeout`

Bounds a **single attempt**. The activity's context is canceled when it elapses, and the attempt fails with a retryable `*workflow.TimeoutError`. The worker stops waiting even if the activity ignores its context, so a hung activity can no longer hold a task slot forever.

### `ScheduleToCloseTimeout`

Bounds the **whole activity**, including retries and retry backoff. Each attempt's deadline is clamped to the remaining budget; when the budget is spent the workflow receives a `*workflow.TimeoutError` and no further attempts are scheduled. It is derived from the deterministic workflow clock, so it replays identically.

### `ScheduleToStartTimeout`

Bounds how long the activity may **sit in its queue** before a worker starts it. When it elapses, the attempt fails with a retryable `*workflow.TimeoutError` instead of running. This catches what a lease cannot: work that is never picked up because no worker consumes the queue, or the queue is rate limited or backed up.

```go
_, err := workflow.ExecuteActivity[int](ctx, options, Activity1).Get(ctx)

var timeoutErr *workflow.TimeoutError
if errors.As(err, &timeoutErr) {
	// the activity (or its retries) ran out of time
}
```

Timeout errors are retryable by default, so they interact with `RetryOptions` like any other error: with retries enabled, a timed-out attempt is retried until `MaxAttempts`, `RetryTimeout`, or `ScheduleToCloseTimeout` is reached.

!!! note
    `ScheduleToStartTimeout` is measured from when the task became claimable, so it needs a real wall-clock reference. In the [tester](testing.md), activities are dispatched immediately, so it never fires on its own; use `tester.WithActivityQueueDelay` to simulate a backed-up queue:

    ```go
    tester := tester.NewWorkflowTester[string](wf, tester.WithActivityQueueDelay(2*time.Minute))
    ```

## Activity heartbeats (progress)

Long-running activities can report progress and confirm they still own their task:

```go
func ImportActivity(ctx context.Context, rows int) error {
	for i := 0; i < rows; i++ {
		if err := importOne(ctx, i); err != nil {
			return err
		}

		// Persisted progress; also renews this activity's lease.
		if err := activity.Heartbeat(ctx, Progress{Done: i + 1, Total: rows}); err != nil {
			if errors.Is(err, activity.ErrLeaseLost) {
				return err // another worker owns this activity now; stop working
			}

			return err
		}
	}

	return nil
}
```

How heartbeats behave:

- `activity.Heartbeat` **writes the last value** passed to it, so operators can see how far a running activity got.
- It **renews the activity's lease** in the same write.
- It is throttled to at most one write per second — calling it in a tight loop is safe and cheap.
- `activity.ErrLeaseLost` is returned when the activity row is no longer owned by this worker (its lease expired and another worker took over). Activities should stop doing work when they see it, rather than finishing work that will be discarded.
- Heartbeat details are stored per attempt and are **not replayed** into the next attempt; they are diagnostics plus a liveness/ownership signal. They are cleared when the activity completes and when a task is re-claimed, so `heartbeat_at` always describes the current owner.
- Backends that do not support heartbeats (and the [tester](testing.md)) make `Heartbeat` a no-op.

## Related

- [Workers & Queues](workers-queues.md) — `TaskTimeout` and stuck-task replacement
- [Error Handling & Retries](errors-retries.md)
- Full design notes: [heartbeat design](../internals/decisions.md)
