---
title: Chaining
description: Start a target workflow when a source workflow finishes, without the source referencing it
---

# Chaining

Chaining adds completion-driven succession to the engine: when instances of a source workflow end, the hook starts a target workflow instance. The source workflow does not have to know about its successor — the rule is registered on the worker and applied **outside the replay path**, so chaining never affects workflow determinism.

It is the "A then B, without editing A" primitive. Temporal has no built-in equivalent.

!!! tip "When to prefer a sub-workflow"
    If the successor is part of the same logical unit and you want its lifetime *owned* by a parent — with the strongest guarantee that it is started as part of the parent's execution — run it as a [sub-workflow](subworkflows.md). Chaining is for decoupled succession where the source should stay unaware of the target.

The hand-off is **best-effort and in-process**: if the process exits after the source commits but before the target is created, the hand-off is lost. Run the successor as a sub-workflow whenever you cannot accept that window.

## Concepts

| Concept | Meaning |
|---|---|
| Rule | In-memory registration: source workflow name + target workflow + inputs + trigger + retry limit. |
| Trigger | Which source outcome fires: `TriggerCompleted` (default), `TriggerFailed`, or `TriggerCanceled`. |
| Hook | A `middleware.Hook` invoked by the worker after a workflow task is committed. It queues a hand-off and returns immediately. |
| Deterministic target ID | The target's instance ID is derived from the chain ID and the source instance ID, so retries are idempotent. |

## Defining chains

Register rules before the worker starts handling tasks:

```go
rules := chain.NewRules(b.Options().Converter)

// Start B when any instance of A completes successfully.
err := rules.Register(chain.ChainSpec{
    ID:     "orders-to-ship",
    Source: OrderWorkflow,
    Target: ShipWorkflow,
    Args:   []any{"standard"},
})

// Start CompensateWorkflow when any instance of ChargeWorkflow fails.
err = rules.Register(chain.ChainSpec{
    ID:      "charge-compensate",
    Source:  ChargeWorkflow,
    Target:  CompensateWorkflow,
    Trigger: chain.TriggerFailed,
})
```

Attach the hook to every worker that processes the source queue:

```go
hook := chain.NewHook(b, rules)

opts := worker.DefaultOptions
opts.Hooks = middleware.Hooks{hook}

w := worker.New(b, &opts)
```

`Rules.Register` is idempotent: registering the same set on every startup replaces each rule by ID. `Rules.Unregister` removes one.

## Semantics

- **Trigger mapping.** A workflow that finishes without an error fires `TriggerCompleted`; one that finishes with an error fires `TriggerFailed`; a canceled workflow fires `TriggerCanceled`.
- **Where it runs.** The hook is invoked after `CompleteWorkflowTask` returns, in the worker that committed the task, and never during replay.
- **In-process.** Rules are not persisted and hooks do not broadcast. A worker only observes completions it commits. If several workers handle the same source queue, register the same rules and attach the hook to each; the one that commits the source's terminal event fires the chain.
- **Best-effort.** The source is already committed when the hook runs, so a crash between commit and target creation loses the hand-off. There is no durable outbox or polling loop.
- **Deterministic target IDs.** The target starts with instance ID `chain.InstanceID(chainID, sourceInstanceID)`. The same source always maps to the same target instance, so a retry resolves to `engine.ErrInstanceAlreadyExists`, which the hook treats as success. Creating the target yourself with that ID is also safe.
- **Retries.** Failures to create the target are retried with exponential backoff (2s doubling, capped at 5m) up to `MaxAttempts` (default 5), then logged and dropped. Configure with `chain.WithRetry`.
- **One target per source per chain.** A source instance produces at most one target per chain. Register multiple chains for fan-out.
- **Shutdown.** `Hook` implements `io.Closer`. A worker calls `Close` on hooks during `WaitForCompletion`, after its task workers drain, so in-flight hand-offs get a chance to finish.
- **Bounded queue.** Hand-offs are queued to a fixed-size worker pool. When the queue is full, new hand-offs are dropped and a warning is logged. Tune with `chain.WithQueueSize` and `chain.WithWorkers`.

## Instrumentation

The hook creates instances through an internal `client.Client`. Pass `ClientOptions` to attach the same instrumentation used elsewhere:

```go
hook := chain.NewHook(b, rules, chain.WithClientOptions(
    client.WithMiddleware(myMetricsMiddleware),
))
```

## Storage

Chaining requires **no schema changes** — no tables, migrations, or background polling loops.

## Related

- [Middleware & Hooks](middleware-hooks.md) — the extension point chaining builds on
- [Sub-Workflows](subworkflows.md) — parent-owned succession
- [Durable Scheduler](scheduler.md) — time-driven succession instead of completion-driven
- Full reference: [chains internals](../internals/chains.md)
