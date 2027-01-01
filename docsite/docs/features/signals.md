---
title: Signals
description: Send messages into running workflows, or start one atomically with a signal
---

# Signals

Signals deliver a message to a running workflow instance. Send one with `client.SignalWorkflow` (or `workflow.SignalWorkflow` from inside another workflow) and receive it with a `SignalChannel`.

## Sending and receiving

```go
// From outside the workflow:
c.SignalWorkflow(ctx, "<instance-id>", "signal-name", "value")

func Workflow(ctx workflow.Context) error {
	// ...

	signalCh := workflow.NewSignalChannel[string](ctx, "signal-name")

	// Pause workflow until signal is received
	workflow.Select(ctx,
		workflow.Receive(signalCh, func(ctx workflow.Context, r string, ok bool) {
			logger.Debug("Received signal:", r)
		}),
	)

	// Continue execution
}
```

!!! note
    Signals can only be delivered to *active* workflow instances. If a workflow instance has completed, `SignalWorkflow` returns `engine.ErrInstanceNotFound`.

## Signaling other workflows from within a workflow

```go
func Workflow(ctx workflow.Context) error {
	if _, err := workflow.SignalWorkflow(ctx, "sub-instance-id", "signal-name", "value").Get(ctx); err != nil {
		// Handle error
	}
	// ...
}
```

This is useful for signaling a sub-workflow from its parent or vice versa.

## Starting a workflow with a signal

`client.SignalWithStart` starts a workflow and delivers a signal in **one atomic operation**:

- If the instance already has an active execution, the signal is delivered to it and no new execution is started.
- If it has no active execution (new, or the previous run finished), a new execution is created and the signal is queued behind its start event.

```go
instance, err := c.SignalWithStart(ctx,
    client.WorkflowInstanceOptions{InstanceID: "batch-42"},
    BatchWorkflow, []any{"input"},
    "start", "go",
)
```

The operation is atomic: either the execution and the signal are both visible or neither is. It requires a backend that implements `engine.WorkflowSignalWithStarter` — the PostgreSQL backend does. Other backends return `client.ErrSignalWithStartNotSupported` rather than falling back to a non-atomic create-then-signal.

## Batch signaling

To signal many instances with the same signal name and argument, use [`BatchSignalWorkflow`](batch-operations.md) — the name is validated and the argument converted once before any item runs.

## Related

- [Batch Operations](batch-operations.md)
- [Sub-Workflows](subworkflows.md)
- [Testing](testing.md) — signals in tests via mock-clock callbacks
