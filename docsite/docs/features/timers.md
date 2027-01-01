---
title: Timers
description: Durable timers that survive process restarts
---

# Timers

Timers let a workflow wait for a point in the future. They are *durable*: the timer state lives in the workflow history, so a process restart does not lose it.

## Scheduling a timer

```go
t := workflow.ScheduleTimer(ctx, 2*time.Second)
_, err := t.Get(ctx)
```

`ScheduleTimer` returns a `Future` you can await. The workflow task completes when the timer fires — even if the worker process restarted in the meantime.

You can optionally name timers for debugging purposes:

```go
t := workflow.ScheduleTimer(ctx, 2*time.Second, workflow.WithTimerName("my-timer"))
```

## Canceling timers

There is no explicit cancel API. Cancel the timer by creating a cancelable workflow context and canceling it:

```go
tctx, cancel := workflow.WithCancel(ctx)
t := workflow.ScheduleTimer(tctx, 2*time.Second)

// Cancel the timer
cancel()
```

!!! warning
    All timers must have either fired or been canceled before a workflow can complete. If the workflow function exits with pending timer futures, an error is returned.

## Testing timers

In the [tester](testing.md), timers are fired automatically by advancing a mock workflow clock, so timer-heavy workflows test instantly instead of waiting. You can register callbacks to fire at specific mock-clock times to send signals or cancel workflows.

## Related

- [Durable Scheduler](scheduler.md) — time-driven *triggers* that start whole workflows
- [Testing](testing.md) — mock clock for fast timer tests
