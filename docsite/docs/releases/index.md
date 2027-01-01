---
title: Releases
description: Release notes for every go-workflows version
---

# Releases

Release notes for every version, newest first. The latest release is [v2.2.0](v2.2.0.md).

!!! note
    These pages are generated from `docs/release-notes/` in the repository at build time — add a new `vX.Y.Z.md` there and it appears here automatically.

## v2

| Version | Highlights |
|---|---|
| [v2.2.0](v2.2.0.md) | Batch control-plane helpers: signal, cancel, terminate, remove many instances |
| [v2.1.0](v2.1.0.md) | Atomic `SignalWithStart` |
| [v2.0.1](v2.0.1.md) | The noun re-exports documented in v2.0.0 are now actually defined, so `engine.Queue`, `engine.WorkflowInstance`, and… |
| [v2.0.0](v2.0.0.md) | v2 public-surface reset: `/v2` module path, `engine` storage port, top-level `postgres` |

## v1

| Version | Highlights |
|---|---|
| [v1.31.0](v1.31.0.md) | Remote Postgres connections are now encrypted by default (with an explicit opt-out for already-protected… |
| [v1.30.0](v1.30.0.md) | Metrics become a documented contract, the backend no longer imports the authoring API, and… |
| [v1.29.0](v1.29.0.md) | The control and execution planes are now separated end to end: schedules are defined… |
| [v1.28.1](v1.28.1.md) | Activity rate limits are enforced again on the claim path, so a queue configured… |
| [v1.28.0](v1.28.0.md) | Executor caching, wake-ups and shutdown get the reliability treatment: cached executors survive long sleeps… |
| [v1.27.0](v1.27.0.md) | Correctness hardening across the Postgres backend, workflow/activity execution, and signal delivery, plus runtime admission… |
| [v1.26.0](v1.26.0.md) | Bounded database operations |
| [v1.25.0](v1.25.0.md) | `ScheduleToStartTimeout` completes the activity timeout triad. It bounds how long an activity may wait… |
| [v1.24.0](v1.24.0.md) | Per-queue activity rate limits. The classic "protect a fragile downstream API" control: give those… |
| [v1.23.1](v1.23.1.md) | Heartbeat bookkeeping fix. No API, schema, or workflow changes. |
| [v1.23.0](v1.23.0.md) | Activity heartbeats: in-flight activities can report progress and confirm they still own their task.… |
| [v1.22.0](v1.22.0.md) | Activity timeouts. Two new opt-in fields on `ActivityOptions` bound how long an activity may… |
| [v1.21.0](v1.21.0.md) | Dead-code cleanup from a completed read-only audit. Groups 1, 2, and 5 of the… |
| [v1.20.1](v1.20.1.md) | Documentation and contributor-workflow fixes; no library code changes — consumers are unaffected. |
| [v1.20.0](v1.20.0.md) | Performance and operability release: fan-out task notifications, bounded connection pools by default, an index… |
| [v1.19.0](v1.19.0.md) | Performance release: faster activity claims, far less idle polling load, and fewer round-trips inside… |
| [v1.18.2](v1.18.2.md) | CI and test fixes; no library code changes — consumers are unaffected. |
| [v1.18.1](v1.18.1.md) | Hardening and cleanup; no API or schema changes. |
| [v1.18.0](v1.18.0.md) | Safe-by-default limits for concurrency, payload size, and TLS. No API or schema changes; each… |
| [v1.17.12](v1.17.12.md) | Removes committed database credentials; no API or schema changes. |
| [v1.17.11](v1.17.11.md) | Security hardening for diagnostics surfaces; no API or schema changes. |
| [v1.17.10](v1.17.10.md) | Connection pool hardening; no API or schema changes. |
| [v1.17.9](v1.17.9.md) | Database migration tooling update; no API or schema changes. |
| [v1.17.8](v1.17.8.md) | PostgreSQL driver update; no API or schema changes. |
| [v1.17.7](v1.17.7.md) | Small correctness and operational fixes; no API or schema changes. |
| [v1.17.6](v1.17.6.md) | Dependency updates only; no API or schema changes. |
| [v1.17.5](v1.17.5.md) | Uses the Go 1.27 standard library UUID, adds a maintenance leader lock, and a… |
| [v1.17.4](v1.17.4.md) | Small hardening and observability. No migrations. |
| [v1.17.3](v1.17.3.md) | History bounds, history paging, and a safer quarantine default. No migrations. |
| [v1.17.2](v1.17.2.md) | Bounds the sub-workflow tree read. Backward-compatible; no migrations. |
| [v1.17.1](v1.17.1.md) | Bounded memory and bounded admin reads. Backward-compatible; no migrations or dependency changes. |
| [v1.17.0](v1.17.0.md) | Adds declarative schedule reconciliation and a single end-to-end sample. No migrations or dependency changes. |
| [v1.16.0](v1.16.0.md) | Adds an optional, diag-style HTTP/JSON **dashboard** package, scheduler management APIs, pagination, a cached stats… |
| [v1.15.1](v1.15.1.md) | Fixes for the scheduler's custom cron parser/matcher. No new dependencies. |
| [v1.15.0](v1.15.0.md) | Hardening and throughput improvements: opt-in batch task claiming, a payload-size budget, TLS configuration for… |
| [v1.14.2](v1.14.2.md) | - Terminal workflow-task completion (finished or continued-as-new) now discards any leftover `pending_events` (and their… |
| [v1.14.1](v1.14.1.md) | - `RemoveWorkflowInstance`, `RemoveWorkflowInstances` (used by retention), and `TerminateWorkflowInstance` now delete `pending_events` and `activities` rows… |
| [v1.14.0](v1.14.0.md) | - `client.ListWorkflowInstances` and `client.GetWorkflowInstance` expose the paginated, filtered instance list to applications (the backend… |
| [v1.13.3](v1.13.3.md) | - `client.GetWorkflowResult` now reads only the latest terminal event via the new optional `backend.WorkflowTerminalEventReader`… |
| [v1.13.2](v1.13.2.md) | - The opt-in LISTEN/NOTIFY listener now reports `workflows.notify.listener.connected` (gauge) and `workflows.notify.listener.reconnects` (counter), so operators… |
| [v1.13.1](v1.13.1.md) | - Seamless notify + adaptive backoff: when the backend supports task-ready notifications, workers now… |
| [v1.13.0](v1.13.0.md) | - Opt-in task-ready notifications (Postgres LISTEN/NOTIFY). Migration `000011` adds triggers on `pending_events` and `activities`… |
| [v1.12.0](v1.12.0.md) | - **Terminate**: `client.TerminateWorkflowInstance`, backed by the optional `backend.WorkflowTerminator` capability. Force-stops an active instance without… |
| [v1.11.5](v1.11.5.md) | - De-flaked `Test_Executor/Close_removes_any_goroutines*`: removed the process-wide `runtime.NumGoroutine()` assertions that could abort before `e.Close()` and… |
| [v1.11.4](v1.11.4.md) | - Hard-crash loops (a task that kills the worker never returns an error) are… |
| [v1.11.3](v1.11.3.md) | - Quarantined instances are now distinguishable from ordinary failures: persist `instances.quarantined` via a transient… |
| [v1.11.2](v1.11.2.md) | - Opt-in quarantine for workflows whose tasks keep failing to execute (executor, metadata/propagator, or… |
| [v1.11.1](v1.11.1.md) | - Added `idx_instances_created_at_instance_id` (`created_at DESC, instance_id DESC`), backing the keyset-paginated instance list (`diag.Backend.GetWorkflowInstancesFiltered`) so… |
| [v1.11.0](v1.11.0.md) | - **Workflow chaining** ("A then B, without editing A"). Register a rule from a… |
| [v1.10.3](v1.10.3.md) | - **Scheduler middleware.** `scheduler.Options.ClientOptions` applies `client.Option`s (notably `client.WithMiddleware`) to the scheduler's internal client. When… |
| [v1.10.2](v1.10.2.md) | - **Scheduler package split.** `scheduler` is now organized as `options.go` (options and errors), `runtime.go`… |
| [v1.10.1](v1.10.1.md) | - **Middleware and hooks are now active.** `client.New` accepts `client.WithMiddleware(...)`, and `worker.Options` exposes `Middlewares`… |
| [v1.10.0](v1.10.0.md) | - **Registration-aware workflow detection.** The analyzer now identifies workflows by how they are registered… |
| [v1.9.1](v1.9.1.md) | - **New tutorial.** Added `docs/tutorial.md`, a concepts-to-code walkthrough adapted from the upstream background series… |
| [v1.9.0](v1.9.0.md) | Durable cron and interval scheduler |
| [v1.8.2](v1.8.2.md) | - **Fixed flaky auto-expiration e2e tests.** The `AutoExpiration` end-to-end tests could delete a completed… |
| [v1.8.1](v1.8.1.md) | - **One workflow instead of four.** `ci.yml` replaces `go.yml`, `bench.yml`, and `docs.yml`. It runs… |
| [v1.8.0](v1.8.0.md) | - **Module path renamed** to `github.com/denisaditya0/go-workflows`. Every import must change; the module no longer… |
| [v1.7.0-postgres](v1.7.0-postgres.md) | PostgreSQL becomes the only backend; promoted instance columns; new diagnostics UI |

