---
title: Sub-Workflows
description: Nested workflows with queue inheritance and parent cancellation
---

# Sub-Workflows

A sub-workflow is a workflow started from inside another workflow. The parent awaits its result through the returned `Future`.

```go
func Workflow1(ctx workflow.Context, msg string) error {
	result, err := workflow.CreateSubWorkflowInstance[int](
		ctx, workflow.SubWorkflowOptions{}, SubWorkflow, "some input").Get(ctx)
	if err != nil {
		return errors.Wrap(err, "could not get sub workflow result")
	}

	logger.Debug("Sub workflow result:", "result", result)

	return nil
}

func SubWorkflow(ctx workflow.Context, msg string) (int, error) {
	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, 35, 12).Get(ctx)
	if err != nil {
		return 0, errors.Wrap(err, "could not get activity result")
	}

	return r1, nil
}
```

## Executing on a specific queue

```go
result, err := workflow.CreateSubWorkflowInstance[int](
	ctx, workflow.SubWorkflowOptions{
		Queue: "my-queue",
	}, SubWorkflow, "some input").Get(ctx)
```

## Default queue behavior

- **Starting a workflow** (top level): the default queue is `default`.
- **Creating a sub-workflow instance**: inherits the queue from the parent workflow instance.
- **Scheduling an activity**: inherits the queue from the parent workflow instance.

## Canceling sub-workflows

Like timers, pass a cancelable context and cancel it:

```go
wctx, cancel := workflow.WithCancel(ctx)
result, err := workflow.CreateSubWorkflowInstance[int](wctx, opts, SubWorkflow, "in").Get(ctx)

// Later: cancel the sub-workflow
cancel()
```

Reacting to cancellation works the same as for workflows canceled via the `Client` — see [Workflows & Activities](workflows-activities.md). Sub-workflows are also canceled automatically when their parent is canceled.

## Sub-workflow vs. chaining

A **sub-workflow** is created by the parent, inside workflow code, and its lifetime is tied to the parent. The parent must reference the child.

A [chain](chaining.md) is registered by an operator: when a source workflow ends, a target starts as an ordinary top-level instance. The source is unaware of the target. Prefer a sub-workflow when the successor is part of the same logical unit and its lifetime must be owned by the parent.

## Related

- [Workflows & Activities](workflows-activities.md)
- [Chaining](chaining.md) — decoupled succession without parent/child ownership
- [Signals](signals.md) — signaling a sub-workflow from its parent
