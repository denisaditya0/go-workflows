# Workflow chaining

Chaining adds completion-driven succession to the engine: when instances of a
source workflow end, the hook starts a target workflow instance. The source
workflow does not have to know about its successor — the rule is registered on
the worker and applied **outside the replay path**, so chaining never affects
workflow determinism.

This is deliberately different from a subworkflow:

- A **subworkflow** is created by the parent, inside workflow code, and its
  lifetime is tied to the parent (`ParentClosePolicy`). The parent must reference
  the child.
- A **chain** is registered by an operator and hands off to an ordinary top-level
  instance. The source is unaware of the target, and the target is independent
  once started.

Chaining is the "A then B, without editing A" primitive. It is closest to a
queue's stream/chain pattern; Temporal has no built-in equivalent.

> **When to prefer a subworkflow.** If the successor is part of the same logical
> unit and you want its lifetime *owned* by a parent — with the strongest
> guarantee that it is started as part of the parent's execution — run it as a
> subworkflow. Chaining is for decoupled succession where the source should stay
> unaware of the target; it is a convenience over explicit orchestration, not a
> replacement for a parent/child relationship.

The hand-off is **best-effort and in-process**. If the process exits after the
source commits but before the target is created, the hand-off is lost. Run the
successor as a subworkflow whenever you cannot accept that window.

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

`Rules.Register` is idempotent: registering the same set on every startup
replaces each rule by ID. `Rules.Unregister` removes one.

## Semantics

- **Trigger mapping.** A workflow that finishes without an error fires
  `TriggerCompleted`; one that finishes with an error fires `TriggerFailed`; a
  canceled workflow fires `TriggerCanceled`.
- **Where it runs.** The hook is invoked after `CompleteWorkflowTask` returns, in
  the worker that committed the task, and never during replay. That makes the
  hand-off exactly-once per appended terminal event *from the completing
  worker's perspective*, and keeps it out of deterministic execution.
- **In-process.** Rules are not persisted and hooks do not broadcast. A worker
  only observes completions it commits. If several workers handle the same source
  queue, register the same rules and attach the hook to each; the one that
  commits the source's terminal event fires the chain.
- **Best-effort.** The source is already committed when the hook runs, so a crash
  between commit and target creation loses the hand-off. There is no durable
  outbox or polling loop. Use a subworkflow when the hand-off must not be lost.
- **Deterministic target IDs.** The target starts with instance ID
  `chain.InstanceID(chainID, sourceInstanceID)`. The same source always maps to
  the same target instance, so a retry resolves to
  `backend.ErrInstanceAlreadyExists`, which the hook treats as success. Creating
  the target yourself with that ID is also safe.
- **Retries.** Failures to create the target are retried with exponential backoff
  (2s doubling, capped at 5m) up to `MaxAttempts` (default 5), then logged and
  dropped. Configure the backoff with `chain.WithRetry`.
- **One target per source per chain.** A source instance produces at most one
  target per chain. Register multiple chains for fan-out.
- **Shutdown.** `Hook` implements `io.Closer`. A worker calls `Close` on hooks
  during `WaitForCompletion`, after its task workers drain, so in-flight
  hand-offs get a chance to finish. If you create a hook without a worker, close
  it yourself.
- **Bounded queue.** Hand-offs are queued to a fixed-size worker pool. When the
  queue is full, new hand-offs are dropped and a warning is logged. Tune with
  `chain.WithQueueSize` and `chain.WithWorkers`.

## Relationship to other features

- **Not `ParentClosePolicy`.** `ParentClosePolicy` governs the lifetime of an
  existing parent/child pair (abandon/terminate/request-cancel the child when the
  parent closes). Chaining creates a *new* top-level instance after a predecessor
  ends; there is no parent/child relationship.
- **Not a substitute for subworkflow ownership.** A hand-off only happens after a
  worker *observes* the source's terminal event. When the parent must own the
  child's lifecycle and start it as part of its own execution, use a subworkflow
  instead.
- **Not the scheduler.** Schedules are time-driven and durable in the backend;
  chains are completion-driven and live in your process.

## Instrumentation

The hook creates instances through an internal `client.Client`. Pass
`ClientOptions` to attach the same instrumentation used elsewhere:

```go
hook := chain.NewHook(b, rules, chain.WithClientOptions(
    client.WithMiddleware(myMetricsMiddleware),
))
```

## Storage

Chaining requires **no schema changes**. There are no tables, migrations, or
background polling loops. This replaces the durable dispatcher that existed in
`v1.11.x`; see `docs/decisions.md` for why.
