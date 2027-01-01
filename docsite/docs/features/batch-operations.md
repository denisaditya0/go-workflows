---
title: Batch Operations
description: Signal, cancel, terminate, or remove many instances in one call
---

# Batch Operations

*New in v2.2.0.* The client exposes batch helpers that fan out single-instance calls to many workflow instances with bounded concurrency, while still reporting every item's outcome.

Available helpers:

| Helper | Purpose |
|---|---|
| `BatchSignalWorkflow` | Signal many instances with the same signal name and argument. The name is validated and the argument converted once before any item runs; a validation or conversion error fails the call with no results. |
| `BatchCancelWorkflowInstances` | Request cancellation for many `*core.WorkflowInstance` values; a nil instance is reported as an item error instead of panicking. |
| `BatchTerminateWorkflowInstances` | Force-stop many instances with the same reason; backends without `engine.WorkflowTerminator` report `engine.ErrNotSupported` per item. |
| `BatchRemoveWorkflowInstances` | Remove an explicit list of finished instances. (`RemoveWorkflowInstances` remains the time-based retention sweep — see [Retention](retention.md).) |

## Usage

```go
results, err := c.BatchTerminateWorkflowInstances(ctx, instances, "stuck after deploy",
	client.WithBatchConcurrency(4))
if err != nil {
	// err is a *client.BatchError when at least one item failed.
	// results still has one entry per input, in input order.
}

results, err = c.BatchSignalWorkflow(ctx, []string{"batch-1", "batch-2"}, "go", "value")
// results[i].InstanceID / ExecutionID / Err
```

## Results and errors

- **`client.BatchResult`** — results always have one entry per input, in input order, even when some items fail. Each entry carries `InstanceID`, `ExecutionID`, and `Err`.
- **`client.BatchError`** — when any item fails, the call returns all results plus a `*BatchError` whose `Unwrap() []error` works with `errors.Is` and `errors.As`, so you can inspect the underlying item failures. Alternatively read each `BatchResult.Err` directly.

## Concurrency

- `client.DefaultBatchConcurrency` (8) is the default.
- `client.WithBatchConcurrency(n)` tunes it per call.
- Items not yet started when the context is canceled fail with `ctx.Err()`.

## Semantics

- **Not transactional.** Each batch item is an independent single-instance call: some items may succeed while others fail. Inspect both the returned `[]BatchResult` and the aggregated error.
- **Middleware wraps every item.** Existing client middleware applies per item.
- **No backend changes.** There are no `engine.Backend` interface changes and no schema migrations; each helper is composed of the existing single-instance operations.

## Related

- [Retention & Cleanup](retention.md) — time-based sweeps vs. explicit lists
- [Quarantine](quarantine.md) — a common source of instances to terminate in bulk
- [Signals](signals.md)
