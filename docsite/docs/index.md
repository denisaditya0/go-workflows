---
title: Home
hide:
  - navigation
  - toc
---

# go-workflows

<div class="hero" markdown>

**Durable workflows engine for Go** — orchestrate long-running processes in plain Go, backed by [PostgreSQL](https://www.postgresql.org), with a built-in durable scheduler for cron and interval triggers.

[Get started](#quickstart){ .md-button .md-button--primary }
[Explore features](features/index.md){ .md-button }

</div>

---

## Why go-workflows?

| | |
|---|---|
| :material-language-go: **Plain Go** | Workflows and activities are ordinary Go functions. Workflows must be deterministic; activities encapsulate side effects. |
| :material-database: **PostgreSQL only** | One battle-tested datastore, one schema, no extra infrastructure. |
| :material-reload: **Durable & replayed** | Workflow state is event-sourced history. Execution survives process restarts. |
| :material-clock-fast: **Built-in scheduler** | Durable cron and interval triggers, multi-process safe. |
| :material-scale-balance: **Horizontal scaling** | Claim tasks with `FOR UPDATE SKIP LOCKED` — no duplication. |
| :material-eye: **Observability** | Diagnostics web UI, JSON dashboard, metrics, `slog` logging. |

## Feature highlights

<div class="grid cards" markdown>

-   **:material-vector-link: Workflows & Activities**

    Write orchestration logic as plain Go functions. Execute activities with typed, generic futures and automatic retries.

    [:material-arrow-right: Workflows & Activities](features/workflows-activities.md)

-   **:material-calendar-clock: Durable Scheduler**

    Cron expressions and fixed intervals stored in Postgres, with overlap/catch-up policies and multi-process safety.

    [:material-arrow-right: Durable Scheduler](features/scheduler.md)

-   **:material-message-text: Signals**

    Send messages into running workflows, or start one atomically with a signal via `SignalWithStart`.

    [:material-arrow-right: Signals](features/signals.md)

-   **:material-server-network: Workers & Queues**

    Combined/split workers, multiple queues with per-queue rate limits, and runtime pause/resume controls.

    [:material-arrow-right: Workers & Queues](features/workers-queues.md)

-   **:material-timer: Timers & Sub-Workflows**

    Durable timers and nested workflows that inherit queues and cancellation from parents.

    [:material-arrow-right: Timers](features/timers.md) [:material-arrow-right: Sub-Workflows](features/subworkflows.md)

-   **:material-lock: Timeouts, Heartbeats & Quarantine**

    Start-to-close/schedule-to-start timeouts; heartbeats with lease renewal; quarantine for poisoned instances.

    [:material-arrow-right: Timeouts & Heartbeats](features/timeouts-heartbeats.md) [:material-arrow-right: Quarantine](features/quarantine.md)

-   **:material-stack-overflow: Batch Operations**

    Signal, cancel, terminate, or remove many instances in one call with bounded concurrency.

    [:material-arrow-right: Batch Operations](features/batch-operations.md)

-   **:material-chart-box: Observability & Testing**

    Diagnostics web UI, JSON dashboard, metrics, `slog` logging, and a workflow tester.

    [:material-arrow-right: Observability](features/observability.md) [:material-arrow-right: Testing](features/testing.md)

</div>

## Quickstart

```bash
docker compose up -d          # start PostgreSQL
cp .env.example .env          # configure POSTGRES_PASSWORD
cd samples/simple && go run .
```

Full walkthrough in the [guide](guide/index.md); concepts in the [tutorial](internals/tutorial.md).
