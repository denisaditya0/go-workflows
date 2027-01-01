---
title: Retention & Cleanup
description: Automatically expire finished workflow instances, or remove them manually
---

# Retention & Cleanup

Finished workflow instances (and their history) stay in PostgreSQL until removed. go-workflows gives you an automatic sweeper and manual APIs.

## Automatic retention

Configure the built-in retention cleaner, which periodically removes finished workflow instances older than the period:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithRetentionPeriod(7 * 24 * time.Hour),
	// optional; defaults to one hour
	engine.WithRetentionCleanInterval(time.Hour),
))
```

The cleaner periodically calls `RemoveWorkflowInstances(RemoveFinishedBefore(now - period))`. Deletes are idempotent, so every worker may run it; the Postgres backend takes a maintenance lock so one replica at a time performs the sweep.

For workflows that frequently use `ContinueAsNew`, `WithRemoveContinuedAsNewInstances()` immediately removes instances that complete via `ContinueAsNew` including their history, instead of retaining them per the retention policy — use it to prevent storage bloat.

## Removing a single instance

```go
err = c.RemoveWorkflowInstance(ctx, workflowInstance)
if err != nil {
	// ...
}
```

`RemoveWorkflowInstance` removes that workflow instance including all history data from the backend. The instance must be in the finished state, otherwise an error is returned.

It removes only the stored data for that `(instance_id, execution_id)` — the instance row, history, attributes, and any queued pending events/activities. It does **not** touch your deployed workflow code or the worker's registry: the workflow remains registered and you can start a new instance with the same ID once the record is gone. Other executions of the same instance ID (e.g. `ContinueAsNew` predecessors) are separate rows and are not affected.

## Removing many instances

Time-based sweep:

```go
err = c.RemoveWorkflowInstances(ctx, engine.RemoveFinishedBefore(time.Now().Add(-24*time.Hour)))
if err != nil {
	// ...
}
```

`RemoveWorkflowInstances` removes all finished workflow instances matching the given condition(s). Currently only `RemoveFinishedBefore` is supported.

Explicit list (v2.2.0):

```go
results, err := c.BatchRemoveWorkflowInstances(ctx, instances)
```

[`BatchRemoveWorkflowInstances`](batch-operations.md) removes an explicit list of finished instances with bounded concurrency and per-item results — see [Batch Operations](batch-operations.md).

## Related

- [Batch Operations](batch-operations.md)
- [Workers & Queues](workers-queues.md) — the retention cleaner runs with the worker/backend lifecycle
