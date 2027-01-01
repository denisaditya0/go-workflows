---
title: Context Propagation
description: Carry request-scoped context values into workflows and activities
---

# Context Propagation

In Go programs it is common to use `context.Context` to pass around request-scoped data such as auth identities, trace IDs, or tenancy. Because workflow execution is durable and replayed, those values cannot simply ride on the context — they must be recorded in history. **Context propagators** do that.

## The interface

```go
type ContextPropagator interface {
	Inject(context.Context, *Metadata) error
	Extract(context.Context, *Metadata) (context.Context, error)

	InjectFromWorkflow(Context, *Metadata) error
	ExtractToWorkflow(Context, *Metadata) (Context, error)
}
```

## Using a propagator

Pass a `ContextPropagator` when creating the backend; go-workflows then propagates context values between activities and workflows:

```go
b := postgres.New(..., postgres.WithBackendOptions(
	engine.WithContextPropagator(myPropagator),
))
```

Values are captured when a workflow starts (or an activity is scheduled) and restored into the `context.Context` of the executing function on whichever worker picks the task up.

The [`context-propagation` sample](../samples/index.md#context-propagation) shows a complete example.

## Related

- [Workflows & Activities](workflows-activities.md) — data conversion for inputs/results
- [Logging](logging.md) — structured loggers in workflows and activities
