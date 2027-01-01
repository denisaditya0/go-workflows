---
title: Logging
description: Structured slog logging with workflow and activity context attached
---

# Logging

go-workflows uses Go's structured logging via `slog`. `slog.Default` is used by default; pass a custom logger with `engine.WithLogger` when creating a backend:

```go
b := postgres.New("localhost", 5432, "user", "password", "workflows",
	postgres.WithBackendOptions(
		engine.WithLogger(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))),
	))
```

## In workflows

```go
logger := workflow.Logger(ctx)
```

The returned logger already has the workflow instance set as a default field.

## In activities

```go
logger := activity.Logger(ctx)
```

The returned logger already has the activity ID and the workflow instance set as default fields.

!!! tip
    In the [tester](testing.md), if you don't specify a logger the default implementation is used. `tester.WithActivityTestState` provides a test activity context so `activity.Logger` works in unit tests.

## Related

- [Observability](observability.md) — metrics and alerting signals
- [Context Propagation](context-propagation.md) — request-scoped values
