---
title: Home
hide:
  - navigation
  - toc
---

# go-workflows

<div class="hero" markdown>

**Durable workflows engine for Go** — orchestrate long-running processes in plain Go, backed by [PostgreSQL](https://www.postgresql.org), with a built-in durable scheduler for cron and interval triggers.

Borrows heavily from [Temporal](https://github.com/temporalio/temporal) (and, as a fork, [Cadence](https://github.com/uber/cadence)) and Azure's [Durable Task Framework (DTFx)](https://github.com/Azure/durabletask). No external orchestrator to run: the engine lives in your process, state lives in your database.

[Get started](#quickstart){ .md-button .md-button--primary }
[Explore features](features/index.md){ .md-button }

</div>

This is a Postgres-only fork of [`cschleiden/go-workflows`](https://github.com/cschleiden/go-workflows). Only PostgreSQL is supported — the upstream SQLite, MySQL, Redis, and in-memory backends are gone — and the fork adds a durable scheduler, heartbeats, quarantine, batch operations, and more.

--------------------------------------------------------------------------------

## Why go-workflows?

| | |
|---|---|
| :material-language-go: **Plain Go** | Workflows and activities are ordinary Go functions. Workflows must be deterministic; activities encapsulate side effects. |
| :material-database: **PostgreSQL only** | One battle-tested datastore, one schema, no extra infrastructure. Events, queues, and schedules all live in Postgres. |
| :material-reload: **Durable & replayed** | Workflow state is event-sourced history. Processes can crash, restart, and scale out; execution resumes by replaying history. |
| :material-clock-fast: **Built-in scheduler** | Durable cron and interval triggers with overlap and catch-up policies, embedded in a worker or standalone. |
| :material-scale-balance: **Horizontal scaling** | Multiple worker processes share the same queues with `FOR UPDATE SKIP LOCKED` claiming — no duplication. |
| :material-eye: **Observability** | Diagnostics web UI, JSON dashboard, metrics client, structured `slog` logging. |

## Feature highlights

<div class="grid cards" markdown>

-   :material-vector-link:{ .lg .middle } **Workflows & Activities**

    ---

    Write orchestration logic as plain Go functions. Execute activities with typed, generic futures and automatic retries.

    [:arrow-right: Workflows & Activities](features/workflows-activities.md)

-   :material-calendar-clock:{ .lg .middle } **Durable Scheduler**

    ---

    Cron expressions and fixed intervals stored in Postgres, with overlap policies, catch-up, pause/resume, and multi-process safety.

    [:arrow-right: Durable Scheduler](features/scheduler.md)

-   :message-text:{ .lg .middle } **Signals**

    ---

    Send messages into running workflows, or start one atomically with a signal via `SignalWithStart`.

    [:arrow-right: Signals](features/signals.md)

-   :server-network:{ .lg .middle } **Workers & Queues**

    ---

    Combined, workflow-only, or activity-only workers. Multiple queues with per-queue rate limits, runtime pause/resume, and adaptive polling.

    [:arrow-right: Workers & Queues](features/workers-queues.md)

-   :timer:{ .lg .middle } **Timers & Sub-Workflows**

    ---

    Durable timers with optional names, and nested workflows that inherit queues and cancellation from their parent.

    [:arrow-right: Timers](features/timers.md){ .md-button } [:arrow-right: Sub-Workflows](features/subworkflows.md){ .md-button }

-   :lock:{ .lg .middle } **Timeouts, Heartbeats & Quarantine**

    ---

    Start-to-close, schedule-to-close, and schedule-to-start timeouts; activity heartbeats with lease renewal; quarantine for poisoned instances.

    [:arrow-right: Timeouts & Heartbeats](features/timeouts-heartbeats.md){ .md-button } [:arrow-right: Quarantine](features/quarantine.md){ .md-button }

-   :stack-overflow:{ .lg .middle } **Batch Operations**

    ---

    Signal, cancel, terminate, or remove many instances in one call with bounded concurrency and per-item results.

    [:arrow-right: Batch Operations](features/batch-operations.md)

-   :chart-box:{ .lg .middle } **Observability & Testing**

    ---

    Diagnostics web UI, JSON dashboard, metrics, `slog` logging — plus a workflow tester with mock clock and activity mocks.

    [:arrow-right: Observability](features/observability.md){ .md-button } [:arrow-right: Testing](features/testing.md){ .md-button }

</div>

The [features section](features/index.md) has a dedicated page for each feature; the full API-level [guide](guide/index.md) covers everything.

## Quickstart

Requires Go and a PostgreSQL database.

```go title="main.go"
--8<-- "includes/quickstart.go"
```

Run it (this is the `samples/simple` example):

```bash
docker compose up -d          # start PostgreSQL
cp .env.example .env          # configure POSTGRES_PASSWORD
cd samples/simple && go run .
# Workflow finished. Result: 59
```

Full walkthrough in the [guide](guide/index.md#writing-workflows); concepts explained step by step in the [tutorial](internals/tutorial.md).

## Where to go next

- :material-book-open-page-variant: **[Features](features/index.md)** — one page per feature, from activities to quarantine.
- :material-format-list-bulleted: **[Guide](guide/index.md)** — the complete API-level reference.
- :material-flask: **[Samples](samples/index.md)** — runnable examples for every feature.
- :material-cog: **[Internals](internals/tutorial.md)** — architecture, control flow, schema, design decisions.
- :material-tag: **[Releases](releases/index.md)** — release notes for every version.
