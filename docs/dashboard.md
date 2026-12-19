# Dashboard (optional HTTP API)

An optional JSON control plane for the engine: workflow inspection and actions,
plus durable-schedule management. Like `diag`, it is **not** part of the engine
loop and nothing imports it unless you mount it. The routes are unauthenticated by
default, so put them behind your own auth or an internal network.

## Wiring

```go
b := postgres.NewPostgresBackendWithDB(db, postgres.WithApplyMigrations(false))
sched, err := scheduler.New(b, nil)
if err != nil { panic(err) }

mux := http.NewServeMux()
mux.Handle("/dashboard/", http.StripPrefix("/dashboard",
    requireAuth(dashboard.NewServeMux(dashboard.Options{
        Reader:    b,             // backend implements diag.Backend, a superset of Reader
        Client:    client.New(b), // *client.Client implements WorkflowControl
        Scheduler: sched,         // optional; schedule routes return 501 when nil
        Registry:  w.Registry(),  // optional; worker exposes it for in-process listing
        QueueControl: w,          // optional; *worker.Worker or *worker.WorkflowOrchestrator
        // Auth: requireAuth,     // optional per-handler wrapper
        // MaxBodyBytes: 1 << 20, // default 1 MiB
        // PageSize: 50,          // default 50, max 200
        // StatsCacheTTL: 2*time.Second, // default 2s; negative disables
    }))))
```

`Reader` is a narrow interface (`GetStats`, filtered instance list, instance,
payloads, history, tree); pass the backend (through `diag.Backend`). `Scheduler`
is optional and is satisfied by `*scheduler.Scheduler` (including `Update`).
`QueueControl` is optional and is satisfied by `*worker.Worker` or
`*worker.WorkflowOrchestrator`; when nil, queue routes return `501`.

## Routes

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/stats` | backend stats |
| GET | `/api/registry` | registered workflow/activity names (in-process only; 501 when `Registry` is nil) |
| GET | `/api/instances` | list instances; `count`, `after_instance`, `after_execution`, `state` (`active/continued/finished/failed/quarantined`), `queue`, `name`, `failed`, `quarantined`, `meta.<key>=<value>` |
| POST | `/api/instances` | create an instance: `{name, instance_id?, queue?, input?}` |
| GET | `/api/instances/{instanceID}/{executionID}` | instance ref + input/result/error; `?history=true&history_limit=500&history_after=<seq>` includes a bounded page (`history_next` when full) |
| GET | `/api/instances/{instanceID}/{executionID}/tree` | sub-workflow tree |
| POST | `/api/instances/{instanceID}/{executionID}/signal` | `{name, input?}` |
| POST | `/api/instances/{instanceID}/{executionID}/cancel` | request cancellation |
| POST | `/api/instances/{instanceID}/{executionID}/terminate` | `{reason?}` force-stop |
| POST | `/api/instances/{instanceID}/{executionID}/remove` | delete a terminal instance |
| GET | `/api/schedules` | list durable schedules; `limit` (default 50, max 200) and `after` (last ID); returns `{items, next}` |
| POST | `/api/schedules` | create: `{id, workflow, cron|interval, queue?, args?, timezone?, start_at?, end_at?, enabled?, overlap?, catchup?}` |
| GET/PUT/DELETE | `/api/schedules/{id}` | get / update / delete |
| POST | `/api/schedules/{id}/pause` \| `/resume` \| `/trigger` | schedule actions |
| GET | `/api/queues/{queue}` | queue admission state: `{queue, paused, rate_limit?}` |
| POST | `/api/queues/{queue}/pause` \| `/resume` | pause or resume polling for a queue |
| PUT | `/api/queues/{queue}/rate-limit` | set an activity rate limit: `{per_second, burst?}` |
| DELETE | `/api/queues/{queue}/rate-limit` | remove the queue's rate limit |

## Behavior

- `args` and workflow `input` are raw JSON, passed to the converter as-is.
- `overlap` is `skip` (default) or `allow`; `catchup` is `none` (default) or `all`.
- `interval` is a Go duration string (`"5m"`). Exactly one of `cron`/`interval` is
  required (validated by the scheduler).
- Errors map to `400` (validation), `404` (missing instance/schedule), `409`
  (duplicate instance or stale schedule), `501` (scheduler or queue control not
  configured), `413` (body over `MaxBodyBytes`).
- `remove` returns `204`; create returns `201`; cancel/terminate/signal return
  `202`.
- Pagination: when a page is full, the response includes
  `next: {instance_id, execution_id}` for instances, or `next: "<schedule id>"` for
  schedules, to pass back as cursor query params.
- `/api/stats` is cached for `StatsCacheTTL` (default 2s) so dashboard polling does
  not run full-table counts on every request.
- The fork has no standalone HTTP-job concept: durable schedules
  (`/api/schedules`) are the time-driven jobs. The registry endpoint lists
  definitions (names only; not descriptions), and only works when the dashboard is
  mounted in the process that owns the worker's registry.

## Exposure

- There is no built-in authentication or CORS. Use `Options.Auth` to wrap every
  handler, or mount the mux behind your gateway. When `Auth` is nil, mounting the
  mux logs a one-time warning (the API exposes payloads and state-changing routes).
- State-changing requests (anything other than GET/HEAD/OPTIONS) are same-origin
  by default: an `Origin`/`Referer` that names another host is rejected with 403,
  and any request with a body must use `Content-Type: application/json` (which a
  cross-site form cannot send without a CORS preflight). Requests without either
  header are treated as non-browser clients, so scripts and CI keep working.
- Set `Options.ActionGuard` to add a CSRF token or extra authorization before
  state-changing requests; set `Options.AllowCrossOriginActions` only together
  with an equivalent guard.
- Bodies must contain exactly one JSON value; trailing data is rejected.
- Prefer a distinct prefix (`/dashboard/`) and keep the port internal.
- The read endpoints rely on the backend's promoted columns; rows written before
  migration `000004`/`000012` may have empty `workflow_name`/`input`/`result`
  (history still has the data).
