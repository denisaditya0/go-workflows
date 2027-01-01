---
title: Error Handling & Retries
description: Structured errors, panic capture, and automatic activity retries with jittered backoff
---

# Error Handling & Retries

## Custom errors

Errors returned from activities and sub-workflows need to be marshalled/unmarshalled by the library, so they are wrapped in a `workflow.Error`. You can access the original type via the `err.Type` field, and a captured stacktrace via `err.Stack()`:

```go
func handleError(ctx workflow.Context, logger log.Logger, err error) {
  var werr *workflow.Error
  if errors.As(err, &werr) {
    switch werr.Type {
      case "CustomError": // a `type CustomError struct...` returned by an activity/subworkflow
        logger.Error("Custom error", "err", werr)
        return
    }

    logger.Error("Generic workflow error", "err", werr, "stack", werr.Stack())
    return
  }

  var perr *workflow.PanicError
  if errors.As(err, &perr) {
    logger.Error("Panic", "err", perr, "stack", perr.Stack())
    return
  }

  logger.Error("Generic error", "err", err)
}
```

## Panics

A panic in an activity is captured by the library and made available as a `workflow.PanicError` in the calling workflow:

```go
r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Activity1, "test").Get(ctx)
if err != nil {
	panic("error getting activity 1 result")
}

var perr *workflow.PanicError
if errors.As(err, &perr) {
	logger.Error("Panic", "err", perr, "stack", perr.Stack())
	return
}
```

## Retries

With the default `DefaultActivityOptions`, activities are **retried up to three times** when they return an error. To keep automatic retries but skip them for certain error types, wrap the error with `workflow.NewPermanentError`:

```go
func Activity1(ctx context.Context, name string) (int, error) {
	if name == "test" {
		// Never retry: the activity will always fail with these inputs
		return 0, workflow.NewPermanentError(errors.New("test is not a valid name"))
	}

	return http.Do("POST", "https://example.com", name)
}
```

### Retry schedule and jitter

Tune the schedule with `FirstRetryInterval`, `BackoffCoefficient`, `MaxRetryInterval`, and `RetryTimeout` on the `RetryOptions`.

When `FirstRetryInterval` is configured, retry delays are jittered by a deterministic ±10% (derived from the workflow's clock and attempt number), so retries from many workflows don't fire in lockstep. The jitter is replay-stable.

### Current attempt

```go
func Activity1(ctx context.Context, name string) (int, error) {
	// Current retry attempt
	attempt := activity.Attempt(ctx)

	return http.Do("POST", "https://example.com", name)
}
```

`activity.Attempt` returns the current attempt number.

## Canceling workflows

Cancellation is a workflow-level error path: when a workflow is canceled, its context is canceled, subsequent activity/sub-workflow scheduling returns errors immediately, and running activities still complete.

```go
err = c.CancelWorkflowInstance(context.Background(), workflowInstance)
```

Cleanup runs in a disconnected context:

```go
func Workflow2(ctx workflow.Context, msg string) (string, error) {
	defer func() {
		if errors.Is(ctx.Err(), workflow.Canceled) {
			// Workflow was canceled. Get new context to perform cleanup activities
			ctx := workflow.NewDisconnectedContext(ctx)

			if err := workflow.ExecuteActivity[any](ctx, workflow.DefaultActivityOptions, ActivityCleanup).Get(ctx); err != nil {
				logger.Error("could not perform cleanup", "err", err)
			}
		}
	}()

	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ActivityCancel, 1, 2).Get(ctx)
	if err != nil { // <- workflow is canceled while this activity is running
		return "", errors.Wrap(err, "could not get ActivityCancel result")
	}

	// r2 will be skipped immediately
	r2, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ActivitySkip, 1, 2).Get(ctx)
	if err != nil {
		return "", errors.Wrap(err, "could not get ActivitySkip result")
	}

	return "some result", nil
}
```

Sub-workflows are canceled when their parent is canceled.

## Cancel vs. terminate

**Cancellation is cooperative**: a workflow that never yields (or ignores cancellation) keeps running. To force-stop an instance without running any of its code, [terminate](batch-operations.md) it:

```go
err := c.TerminateWorkflowInstance(ctx, workflowInstance, "stuck after deploy")
```

Terminate transitions the instance to `Finished` immediately, appends a `WorkflowExecutionTerminated` history event (so `GetWorkflowResult` returns `client.ErrWorkflowTerminated`), discards its queued work, and records the promoted error. It is idempotent, and requires a backend implementing `engine.WorkflowTerminator` (PostgreSQL does).

Use **cancel** when the workflow should clean up; use **terminate** when it must stop now.

## Related

- [Timeouts & Heartbeats](timeouts-heartbeats.md) — timeout errors are retryable and compose with retries
- [Quarantine](quarantine.md) — bounding *workflow task* failures (different from activity retries)
