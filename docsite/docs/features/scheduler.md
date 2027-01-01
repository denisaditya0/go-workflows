---
title: Durable Scheduler
description: Cron and interval triggers stored in PostgreSQL, with overlap and catch-up policies
---

# Durable Scheduler

The scheduler adds durable, cron- and interval-driven triggers to the engine. A schedule is stored in PostgreSQL; when due it creates a workflow instance, which then runs through the normal worker flow. Because the trigger state lives in the database, the scheduler can run **embedded in a worker** or **standalone** in its own process — multiple scheduler processes are safe.

## Creating schedules

```go
schedules := client.New(b).Schedules() // management only; does not start a loop

// Fixed interval
_, err := schedules.Create(ctx, client.ScheduleSpec{
	ID:       "cleanup",
	Workflow: CleanupWorkflow,
	Interval: 15 * time.Minute,
})

// Cron expression (5 fields, optional seconds field, or an @macro)
_, err = schedules.Create(ctx, client.ScheduleSpec{
	ID:       "report-daily",
	Workflow: ReportWorkflow,
	Cron:     "0 9 * * mon-fri",
	TimeZone: "America/New_York",
})
```

Exactly one of `Cron` and `Interval` must be set. Cron supports `*`, lists, ranges, steps, month/weekday names, `?`, and the macros `@yearly`, `@monthly`, `@weekly`, `@daily`, `@hourly`, and `@every <duration>`.

## Running the firing loop

Embedded in a worker:

```go
w := worker.New(b, worker.WithScheduler(&worker.ScheduleOptions{
	PollInterval:  time.Second,
	LeaseDuration: 30 * time.Second,
	BatchSize:     50,
}))
```

Standalone in its own process:

```go
sched, err := worker.NewScheduler(b, &worker.ScheduleOptions{PollInterval: time.Second})
if err != nil {
	panic(err)
}
if err := sched.Start(ctx); err != nil {
	panic(err)
}
defer sched.Stop()
```

## Managing schedules

Management methods on `*client.ScheduleClient`: `Get`, `List`, `Pause`, `Resume`, `Trigger`, `Delete`.

Two policies control what happens at the edges:

- **Overlap** (`OverlapSkip` / `OverlapAllow`) — what happens when the previous run is still active. `skip` (default) skips the firing; `allow` runs concurrently.
- **Catch-up** (`CatchupNone` / `CatchupAll`) — what happens when fires were missed during downtime. `none` (default) skips missed fires; `all` runs one instance per missed fire.

## Multi-process safety

Multiple scheduler processes are safe: due schedules are **leased** before firing, and firing advances `NextRunAt` with a compare-and-swap, so a due schedule fires exactly once even with many schedulers.

!!! note
    Schedules are stored via `engine.ScheduleStore`. The PostgreSQL backend implements it; `client.Schedules()` returns `client.ErrSchedulesNotSupported` (and `worker.NewScheduler` returns `worker.ErrSchedulesNotSupported`) for a backend that does not.

## Schedules from the dashboard

The JSON [dashboard](diagnostics.md) exposes schedule routes (`GET/POST /api/schedules`, pause/resume/trigger per ID), so schedules can be managed over HTTP.

## Related

- Full reference: [Scheduler internals](../internals/scheduler.md)
- [Workers & Queues](workers-queues.md) — embedding the scheduler in a worker
- [Retention & Cleanup](retention.md)
