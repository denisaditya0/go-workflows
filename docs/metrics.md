# Metrics

The engine emits metrics through `backend/metrics.Client`; there is no built-in
exporter. The backend defaults to a no-op client, so metrics cost one interface
call until you pass an implementation:

```go
b := postgres.NewPostgresBackend(..., postgres.WithBackendOptions(
    backend.WithMetrics(myClient), // nil keeps the no-op client
))
```

`backend/metrics/keys` is the contract: it declares every emitted name, its
kind, unit and allowed tags. Emit through those constants.

## Kinds and units

| Kind | Meaning | Unit convention |
|---|---|---|
| `Counter` | Monotonic count of events | whatever the counter describes (`tasks`, `errors`, …) |
| `Gauge` | Instantaneous value | described per key (`entries`, `boolean`, …) |
| `Timing` | A duration | clients should expose seconds (`time.Duration` is passed) |
| `Distribution` | A numeric sample (histogram candidate) | described per key; today only batch sizes (`tasks`) |

`WithTags` returns a client with extra labels; implementations must not mutate
the caller's tag map or the receiver. `NewTimer(...).Stop()` is idempotent and
records a `Timing`.

**Cardinality rule:** only the tag keys declared for a metric may be emitted,
and values must be bounded (queue, fixed event type, developer-registered
activity name, fixed reason). Never tag instance/execution IDs, user metadata or
payload values.

## Keys

| Key | Kind | Unit | Tags | Notes |
|---|---|---|---|---|
| `workflows.workflow.created` | counter | instances | — | created through a client |
| `workflows.workflow.finished` | counter | instances | `subworkflow`, `continued_as_new` | terminal state reached |
| `workflows.workflow.task.processed` | timing | seconds | `event` | workflow task execution time |
| `workflows.workflow.task.time_in_queue` | timing | seconds | `event` | scheduler delay before claim |
| `workflows.workflow.task.failed` | counter | tasks | — | task returned an error |
| `workflows.worker.task.panic` | counter | tasks | — | recovered panic in task processing |
| `workflows.worker.task.poll_error` | counter | errors | `kind` | poll failed without work |
| `workflows.worker.task.lease_lost` | counter | tasks | `kind` | heartbeat extend failed |
| `workflows.worker.task.stuck` | counter | tasks | `kind`, `reason` | timeout/lease-lost/drain |
| `workflows.workflow.cache.size` | gauge | entries | — | executor cache size |
| `workflows.workflow.cache.eviction` | counter | entries | `reason` | executor cache evictions |
| `workflows.activity.task.scheduled` | counter | tasks | — | scheduled by a workflow task |
| `workflows.activity.task.processed` | timing | seconds | `activity` | attempt execution time |
| `workflows.activity.task.time_in_queue` | timing | seconds | `activity` | delay before claim |
| `workflows.activity.task.failed` | counter | attempts | `activity` | attempts that errored |
| `workflows.activity.task.abandoned` | counter | attempts | `activity` | goroutine still running after abandon |
| `workflows.notify.listener.connected` | gauge | boolean | — | 1 while LISTEN is connected |
| `workflows.notify.listener.reconnects` | counter | reconnects | — | listener reconnect attempts |
| `workflows.workflow.task.batch_size` | distribution | tasks | — | tasks claimed per poll |
| `workflows.activity.task.batch_size` | distribution | tasks | — | tasks claimed per poll |
| `workflows.workflow.task.claim_duration` | timing | seconds | — | claim round-trip |
| `workflows.activity.task.claim_duration` | timing | seconds | — | claim round-trip |
| `workflows.scheduler.tick.claimed` | counter | schedules | — | due schedules claimed |
| `workflows.scheduler.claim_duration` | timing | seconds | — | schedule claim round-trip |
| `workflows.scheduler.fire` | counter | fires | — | instance created or already existed |
| `workflows.scheduler.skip` | counter | fires | `reason` | overlap/ended |
| `workflows.scheduler.error` | counter | errors | — | fire failed |

`kind` is `workflow` or `activity`; `reason` is a fixed value (`timeout`,
`lease lost`, `drain timeout`, `overlap`, `ended`).

The ready-made `internal/metricstest.Recorder` is available for tests; there is
no Prometheus exporter in the module. A future exporter can be a separate opt-in
module that implements `metrics.Client` and translates these keys (dots are not
valid Prometheus names; map them, e.g. `workflows.workflow.task.processed` →
`workflows_workflow_task_processed`).
