---
title: Quarantine
description: Automatic dead-lettering of repeatedly failing workflow tasks
---

# Quarantine

Some workflow tasks can never succeed: a panic during execution, a replay mismatch, a history-size overrun — the engine already fails those workflows. But a task that fails *before* producing a result — executor construction, metadata/propagator, or replay-load errors — is retried indefinitely by default, burning worker slots forever.

Quarantine bounds that. It is **opt-in**:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithMaxWorkflowTaskAttempts(5),
))
```

## How it works

After that many consecutive task failures (graceful errors) or expired leases (a task that crashes the worker and never returns), the instance is:

1. Completed as **failed** with the last error
2. Marked `instances.quarantined = true`, so it **stops being scheduled**

The counter resets on any successful completion, and cancellations never count toward it.

- Default threshold: `10` (set `0` to disable)
- Only backends implementing `engine.WorkflowTaskFailureRecorder` honor it — the PostgreSQL backend does.

## Observing quarantined instances

- **Diagnostic UI**: filter the instance list with `?state=quarantined` — see [Diagnostic UI & Dashboard](diagnostics.md)
- **Dashboard API**: `GET /api/instances?state=quarantined`
- **SQL**: `SELECT count(*) FROM instances WHERE quarantined;`

`engine.InstanceFilter` also has a `QuarantinedOnly` flag for programmatic listing via `client.ListWorkflowInstances`.

## Alerting

A quarantined count that grows without operator action is one of the [suggested alerts](observability.md). Treat quarantined instances like a dead-letter queue: inspect the recorded error, fix the deployed workflow code, and remove or re-create the instance.

## Related

- [Workers & Queues](workers-queues.md) — stuck tasks and replacement slots
- [Observability](observability.md) — `workflows.workflow.task.failed` metric
- [Error Handling & Retries](errors-retries.md) — activity-level retries (different mechanism)
