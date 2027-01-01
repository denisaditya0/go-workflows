---
title: Workers & Queues
description: Combined or split workers, multiple queues, rate limits, and polling controls
---

# Workers & Queues

Workers execute workflows and activities. They poll task queues in PostgreSQL and claim tasks with `FOR UPDATE SKIP LOCKED`, so **multiple worker processes can share the same backend without duplicating work**.

## Worker types

```go
defaultWorker := worker.New(mb, &worker.Options{})

workflowWorker := worker.NewWorkflowWorker(b, &worker.WorkflowWorkerOptions{})

activityWorker := worker.NewActivityWorker(b, &worker.ActivityWorkerOptions{})
```

- The **default worker** listens to both workflow and activity queues
- A **workflow worker** only listens to workflow queues
- An **activity worker** only listens to activity queues

All workers share the same interface: register workflows and activities, start the worker, and on shutdown wait for pending tasks:

```go
defaultWorker.RegisterWorkflow(Workflow1)
defaultWorker.RegisterActivity(Activity1)

ctx, cancel := context.WithCancel(context.Background())
defaultWorker.Start(ctx)

cancel()
defaultWorker.WaitForCompletion()
```

## Queues

Workers can pull workflow and activity tasks from different queues. By default workers listen to two queues:

- `default`
- `_system_` for system workflows and activities

Every worker always pulls from `_system_`, but you can configure additional queues via the `Queues` option on the worker options structs. Pass a queue when starting workflows, creating sub-workflow instances, or scheduling activities — see the defaults in [Sub-Workflows](subworkflows.md#default-queue-behavior).

## Rate limiting activities

Queues are also the unit of rate limiting. Give the activities that call a fragile dependency their own queue and cap how fast that queue starts tasks:

```go
w := worker.New(b, &worker.Options{
	ActivityWorkerOptions: worker.ActivityWorkerOptions{
		ActivityQueues: []workflow.Queue{"default", "billing-api"},
		ActivityRateLimits: map[workflow.Queue]worker.QueueRateLimit{
			"billing-api": {PerSecond: 5, Burst: 10},
		},
	},
})
```

```go
// These start at most 5/s (after a 10-task burst).
workflow.ExecuteActivity[T](ctx, workflow.ActivityOptions{Queue: "billing-api"}, Charge, order)
```

Details that matter:

- **The gate is applied at claim time.** A throttled queue is simply not polled, so excess tasks wait in the database. They do not occupy a worker slot and do not burn an activity lease while waiting.
- **Other queues are unaffected.** `default` keeps running at full speed — one slow dependency cannot starve unrelated work.
- **The limit is per worker process.** With N workers the effective ceiling is N × `PerSecond`. Size accordingly, or run one dedicated worker for a strict global cap.
- `Burst` allows a back-to-back start after an idle period; values below 1 are treated as 1. `PerSecond <= 0` disables the limit for that queue.
- With batching enabled, a batch claim is capped to the tokens available, so batching does not overshoot the rate.

## Runtime admission controls

Throttle workers while running without resizing the database pool:

```go
// Pause a queue: pollers stop claiming it; in-flight tasks finish normally.
w.PauseQueue("billing-api")
w.ResumeQueue("billing-api")

// Change or clear a queue's activity rate limit at runtime.
w.SetActivityRateLimit("billing-api", worker.QueueRateLimit{PerSecond: 2, Burst: 4})
w.ClearActivityRateLimit("billing-api")
```

- `PauseQueue` stops both workflow and activity polling for the queue (the gate is shared by the engine workers). In-flight tasks complete; new tasks wait until `ResumeQueue`.
- `SetActivityRateLimit` takes effect on the next poll and resets that queue's burst bucket to full. A workflow-only worker has no activity worker, so `SetActivityRateLimit` returns an error.
- `ActivityRateLimit(queue)` returns the current limit, if any.

Budget worker concurrency against the fixed pool:

```text
MaxParallelWorkflowTasks + MaxParallelActivityTasks + pollers + headroom <= MaxOpenConns
```

The Postgres LISTEN connection (when notifications are enabled) and any health or dashboard connections also count against `MaxOpenConns`. These controls are per process by design; a strict cross-worker cap needs coordination in the backend.

## Polling and shutdown tuning

Each worker polls its queue(s). Key options:

| Option | Meaning | Default |
|---|---|---|
| `WorkflowPollingInterval` / `ActivityPollingInterval` | Base poll cadence | 200ms |
| `MaxWorkflowPollingInterval` / `MaxActivityPollingInterval` | Cap for adaptive backoff | 2s (30s with task notifications) |
| `WorkflowBatchSize` / `ActivityBatchSize` | Tasks claimed per poll | 1 |
| `MaxParallelWorkflowTasks` / `MaxParallelActivityTasks` | Concurrent execution caps | 100 each (negative = no limit) |
| `DrainTimeout` | Bound on `WaitForCompletion` | 0 (wait indefinitely) |
| `TaskTimeout` | Bound a single task | 0 (disabled) |

Adaptive backoff: the interval grows on consecutive empty polls (doubling, capped at the maximum) and resets as soon as a poll finds work. Set a negative max to disable backoff (fixed cadence), or a positive value to pick your own cap.

Batching claims several tasks in a single `FOR UPDATE SKIP LOCKED` transaction, cutting round-trips under load. Claimed tasks still respect the parallel-task caps.

```go
w := worker.New(b, &worker.Options{
	MaxWorkflowPollingInterval: 2 * time.Second,
	MaxActivityPollingInterval: 2 * time.Second,
	DrainTimeout:               30 * time.Second,
})
```

!!! warning "Set `DrainTimeout` in production"
    With the default `0`, `WaitForCompletion` waits indefinitely, so a genuinely stuck task can hang shutdown. A bounded value cancels in-flight tasks so the process can exit.

To shut down cleanly: cancel the context passed to `worker.Start`, then call `WaitForCompletion`. Pollers stop, in-flight tasks drain (bounded by `DrainTimeout`), and hooks implementing `io.Closer` are closed; the retention cleaner and the LISTEN/NOTIFY listener stop with the worker/backend.

## Task-ready notifications (PostgreSQL)

Workers poll on a fixed cadence by default. On PostgreSQL you can opt into `LISTEN/NOTIFY` so a worker polls immediately when new work is enqueued:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithTaskNotifications(),
))
```

With notifications enabled the worker also turns on adaptive backoff automatically (`MaxPollingInterval` defaults to 30s, multiplier 2.0), so it polls frequently only after a wakeup and backs off while idle. Polling remains the fallback if a notification is missed. The listener uses one connection from the pool and reports `workflows.notify.listener.connected` (gauge) and `workflows.notify.listener.reconnects` (counter) so missed-wakeup windows are visible.

## Stuck tasks and replacement slots

When a task exceeds `TaskTimeout`, loses its lease (a heartbeat extend fails), or is still running at `DrainTimeout`, the worker marks it stuck:

```go
w := worker.New(b, &worker.Options{
	TaskTimeout:          30 * time.Second,
	MaxStuckReplacements: 2,
	TaskStuckHandler: func(info worker.TaskStuckInfo) {
		logger.Error("task stuck",
			"kind", info.Kind,
			"task", info.TaskID,
			"reason", info.Reason,
			"replacement_granted", info.ReplacementGranted,
			"max_replacements_reached", info.MaxReplacementsReached)
	},
})
```

- When `MaxStuckReplacements > 0`, a stuck task frees its worker slot early (bounded by the cap, per engine worker) so another task can run while the stuck goroutine unwinds. When the cap is reached, no more slots are freed and the worker logs that a restart is recommended so a supervisor can recycle the process.
- `TaskStuckInfo.Reason` is `timeout`, `lease lost`, or `drain timeout`.
- The handler may be called concurrently from task goroutines.

## Dashboard queue controls

If you serve `dashboard.NewServeMux`, pass the worker as `Options.QueueControl` to expose runtime admission controls (wrapped by `Options.Auth` when set):

- `GET /api/queues/{queue}` — current paused and rate-limit state
- `POST /api/queues/{queue}/pause` and `/resume`
- `PUT /api/queues/{queue}/rate-limit` with `{"per_second": 5, "burst": 2}`
- `DELETE /api/queues/{queue}/rate-limit`

Without `QueueControl`, these routes return `501 Not Implemented`. See [Diagnostic UI & Dashboard](diagnostics.md).

## Related

- [Time-outs & Heartbeats](timeouts-heartbeats.md) — how leases interact with heartbeats
- [Quarantine](quarantine.md) — what happens when tasks keep crashing
- [Observability](observability.md) — backlog metrics and alerting
