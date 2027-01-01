---
title: Overview
description: Every feature of the go-workflows durable workflows engine, one page per feature
---

# Features

go-workflows is an embedded engine for orchestrating long-running processes — *workflows* — written in plain Go, with all state persisted in PostgreSQL. This section has one page per feature. For the raw API-level reference, see the [guide](../guide/index.md).

## Execution model

| Feature | What it gives you |
|---|---|
| [Workflows & Activities](workflows-activities.md) | Plain Go functions for orchestration logic (deterministic) and side effects (retried). Typed futures, registration on workers. |
| [Timers](timers.md) | Durable, named timers that survive process restarts. |
| [Sub-Workflows](subworkflows.md) | Nested workflows with queue inheritance and parent cancellation. |
| [Signals](signals.md) | Message passing into running workflows, plus atomic `SignalWithStart`. |
| [ContinueAsNew](workflows-activities.md#continueasnew) | Restart a workflow with fresh history to keep histories small. |

## Operations

| Feature | What it gives you |
|---|---|
| [Durable Scheduler](scheduler.md) | Cron- and interval-driven triggers stored in Postgres, with overlap/catch-up policies, pause/resume, and multi-process leasing. |
| [Workers & Queues](workers-queues.md) | Combined/split workers, multiple queues, per-queue rate limits, runtime pause/resume, adaptive polling, task batching. |
| [Batch Operations](batch-operations.md) | Signal, cancel, terminate, or remove many instances in one call, with bounded concurrency and per-item results. |
| [Retention & Cleanup](retention.md) | Automatic expiration of finished instances plus manual removal APIs. |
| [Quarantine](quarantine.md) | Automatic dead-lettering of repeatedly failing or crashing workflow tasks. |

## Resilience

| Feature | What it gives you |
|---|---|
| [Error Handling & Retries](errors-retries.md) | Structured workflow errors, panic capture, automatic activity retries with jittered backoff and permanent errors. |
| [Timeouts & Heartbeats](timeouts-heartbeats.md) | Per-attempt and overall activity timeouts; heartbeats that report progress and renew leases. |
| [Chaining](chaining.md) | Start a target workflow when a source workflow finishes, without the source referencing it. |

## Extensibility & tooling

| Feature | What it gives you |
|---|---|
| [Middleware & Hooks](middleware-hooks.md) | Wrap client and worker operations (metrics, tracing, logging) and observe committed events. |
| [Context Propagation](context-propagation.md) | Carry request-scoped `context.Context` values into workflows and activities. |
| [Logging](logging.md) | Structured `slog` logging with workflow/activity context attached. |
| [Observability](observability.md) | Diagnostics web UI, JSON dashboard, metrics contract, alerting signals. |
| [Testing](testing.md) | `WorkflowTester` with mock clock, activity mocks, and activity test state. |
