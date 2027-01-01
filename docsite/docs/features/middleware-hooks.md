---
title: Middleware & Hooks
description: Wrap operations for metrics/tracing/logging and observe committed events
---

# Middleware & Hooks

go-workflows has two optional extension points in the `middleware` package:

- **`Middleware`** wraps an operation. It receives the parameters and a `next` function; call `next` to continue, and run code before and/or after. Use it for metrics, tracing adapters, logging, and client-call retries.
- **`Hook`** observes committed events. It cannot veto, delay, or modify anything. Use it for event streams, metrics, and audit logs.

Configure client middleware with `client.WithMiddleware`, and worker middleware and hooks through `worker.Options`. The first middleware is outermost. Client middleware wraps create, cancel, signal, terminate, and remove; worker middleware wraps workflow and activity task execution.

```go
type loggingMiddleware struct {
	middleware.MiddlewareBase
}

func (m *loggingMiddleware) ExecuteActivity(ctx context.Context, params *middleware.ActivityTaskParams, next func(context.Context) error) error {
	start := time.Now()
	err := next(ctx)
	// params.Err is the activity's error; params.Result is set only on success.
	// Record start, duration, params.Err, params.Result, ...
	return err
}

opts := worker.DefaultOptions
opts.Middlewares = middleware.Middlewares{&loggingMiddleware{}}
opts.Hooks = middleware.Hooks{
	middleware.HookFunc(func(ctx context.Context, ev *middleware.Event) {
		// ev.Instance, ev.Queue, ev.WorkflowName, ev.History are populated.
		// ev.History is an event that was just appended to history.
	}),
}

w := worker.New(b, &opts)
c := client.New(b, client.WithMiddleware(&loggingMiddleware{}))
```

## Hook guarantees

- Hooks are invoked only **after a workflow task commits**, never during replay.
- The same event is observed once as it is appended to history.
- Events committed by the client (create, signal, cancel) and by activities are observed when the workflow task moves them into history.
- Middleware and hooks must **never change the events a workflow produces** — doing so would break deterministic replay.
- Embed `middleware.MiddlewareBase` or `middleware.HookBase` so future additions do not break your implementations.

## SignalWithStart middleware

`client.SignalWithStart` has an optional dedicated hook: `middleware.SignalWithStartMiddleware`, exposed as `Middlewares.SignalWithStart`. The base `Middleware` interface did not grow. `SignalWithStartParams.Created`/`Target` are filled in after the backend call.

## What hooks power

Chaining ([Workflow Chaining](chaining.md)) is implemented as a `middleware.Hook` invoked by the worker after a workflow task is committed — the same extension point available to your code.

## Related

- [Observability](observability.md) — metrics via middleware
- [Chaining](chaining.md) — a hook-based feature
