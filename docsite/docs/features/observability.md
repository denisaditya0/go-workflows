---
title: Observability
description: Diagnostics web UI, JSON dashboard, metrics contract, and alerting signals
---

# Observability

go-workflows ships tooling to see what the engine is doing: a server-rendered diagnostics UI, an optional JSON dashboard, a metrics client interface, and structured logging.

## Metrics

The engine emits metrics through `engine/metrics.Client`; there is no built-in exporter. The backend defaults to a no-op client, so metrics cost one interface call until you pass an implementation:

```go
b := postgres.New(..., postgres.WithBackendOptions(
    engine.WithMetrics(myClient), // nil keeps the no-op client
))
```

`engine/metrics/keys` is the contract: it declares every emitted name, its kind, unit and allowed tags. Emit through those constants.

| Kind | Meaning | Unit convention |
|---|---|---|
| `Counter` | Monotonic count of events | whatever the counter describes (`tasks`, `errors`, …) |
| `Gauge` | Instantaneous value | described per key (`entries`, `boolean`, …) |
| `Timing` | A duration | clients should expose seconds (`time.Duration` is passed) |
| `Distribution` | A numeric sample (histogram candidate) | described per key; today only batch sizes (`tasks`) |

`WithTags` returns a client with extra labels; implementations must not mutate the caller's tag map or the receiver. `NewTimer(...).Stop()` is idempotent and records a `Timing`.

**Cardinality rule:** only the tag keys declared for a metric may be emitted, and values must be bounded (queue, fixed event type, developer-registered names). The full key catalogue lives in [Metrics internals](../internals/metrics.md).

## Signals worth wiring up

- `workflows.notify.listener.connected` (gauge) — `0` means wakeups are not flowing and workers fall back to polling.
- `workflows.notify.listener.reconnects` (counter) — listener churn / missed-wakeup windows.
- `workflows.workflow.task.failed` (counter) — task execution failures heading toward [quarantine](quarantine.md).
- Quarantined instances: `SELECT count(*) FROM instances WHERE quarantined;`.
- Backlog: `engine.GetStats` (per-queue active/pending) or the diag list filters.

Suggested alerts:

- A sustained rate of listener reconnects
- A rising `workflows.workflow.task.failed`
- A quarantined count that grows without operator action

## Related

- [Diagnostic UI & Dashboard](diagnostics.md)
- [Metrics internals](../internals/metrics.md) — the full key catalogue
- [Logging](logging.md)
