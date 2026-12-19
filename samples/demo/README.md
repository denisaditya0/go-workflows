# Demo: feature tour and dashboards

A single runnable process that exercises the library's main features and mounts
both observability surfaces on one port:

| URL | What it is |
| --- | --- |
| `http://127.0.0.1:3000/` | Landing page: live stats, feature checklist, one-click scenarios, queue and schedule controls |
| `http://127.0.0.1:3000/diag/` | Server-rendered diagnostics UI (`diag/templ`): instances, history, sub-workflow trees, cancel/terminate/remove |
| `http://127.0.0.1:3000/dashboard/` | JSON control plane (`dashboard`): instances, schedules, queues, registry |

## Run

```bash
# from the repository root
docker compose up -d          # or: pg.bat start (portable local Postgres)
go run ./samples/demo
```

Then open <http://127.0.0.1:3000/>.

The sample creates a dedicated `demo` database and recreates it on every start,
so runs are isolated. It binds to loopback only: the diagnostics UI exposes
workflow payloads and state-changing actions and is unauthenticated by default.

## What is seeded

On startup the demo creates instances covering the interesting states:

- **Completed:** `demo-hello`, `demo-tree`, `demo-parallel`, `demo-timer`,
  `demo-retry`, `demo-complex`, `demo-info`, `demo-queue-run`, `demo-rate-limit`
- **Failed:** `demo-error`, `demo-panic`, and the terminated `demo-terminated`
- **Continued-as-new:** `demo-continue` (three executions, linked by
  `PreviousExecutionID`)
- **Active:** `demo-long` (cancel/terminate it from the UI) and `demo-signal`
  (send it an `approve` signal from the landing page)
- **Queued on a paused queue:** `demo-paused-run` on `demo-paused`
- **Chained:** completing `demo-chain-source` starts the `ChainShip` workflow

Two durable schedules (`demo-interval`, `demo-cron`) are created too.

## Scenarios

Use the **Run a scenario** form on the landing page, or `POST /run` with
`scenario=<name>`:

| Name | Demonstrates |
| --- | --- |
| `hello` | activity execution |
| `tree` | sub-workflow tree |
| `parallel` | `workflow.Go` + `WaitGroup` |
| `timer` | durable timer |
| `signal` | signal channels |
| `long` | active instance for cancel/terminate |
| `continue` | `ContinueAsNew` lineage |
| `retry` | activity retries with backoff |
| `error` | failing workflow |
| `panic` | panic inside workflow code |
| `complex` | nested struct input/output |
| `info` | `InstanceExecutionDetails` |
| `queue` | custom workflow queue |
| `rate-limit` | activity queue with a rate limit |
| `paused` | tasks accumulating on a paused queue |
| `chain` | completion-driven chaining |
| `terminated` | create + force-terminate |

## Queue and schedule controls

The landing page can pause/resume any queue, set or clear an activity rate limit,
and create/pause/resume/trigger/delete schedules. These call the same
`worker.Worker` and `scheduler.Scheduler` APIs the JSON dashboard uses, so you can
compare the HTML and JSON views of the same state.

## JSON endpoints worth opening

- `/dashboard/api/stats`
- `/dashboard/api/registry`
- `/dashboard/api/instances?state=failed`
- `/dashboard/api/instances?state=continued`
- `/dashboard/api/instances/{instanceID}/{executionID}?history=true`
- `/dashboard/api/instances/{instanceID}/{executionID}/tree`
- `/dashboard/api/schedules`
- `/dashboard/api/queues/demo-rate-limited`

Note: the outer mux strips `/dashboard/` before the `dashboard` package sees the
request, which is why its routes appear under `/dashboard/api/...` here.
