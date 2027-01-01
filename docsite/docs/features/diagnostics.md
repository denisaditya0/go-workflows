---
title: Diagnostic UI & Dashboard
description: Server-rendered diagnostics UI and an optional JSON control plane
---

# Diagnostic UI & Dashboard

Two optional HTTP surfaces for inspecting and operating workflows. Neither is part of the engine loop — nothing imports them unless you mount them.

!!! danger "Security"
    The diagnostics UI, the `diag.NewServeMux` JSON API, and the dashboard are **unauthenticated by default**. They expose workflow inputs, results, and error payloads, and can cancel, terminate, and remove instances. Bind them to loopback (`127.0.0.1`), or set `Auth` options before serving them on any other interface. Do **not** expose `/diag` publicly.

## Diagnostics web UI

A server-rendered UI served via `diag/templ.NewServeMux`. It reads directly from an `engine.Visibility` backend:

```go
m := http.NewServeMux()
m.Handle("/diag/", http.StripPrefix("/diag", templ.NewServeMux(b)))
go http.ListenAndServe("127.0.0.1:3000", m)
```

It provides a paginated, filterable list of workflow instances (state, queue, workflow name, and a `?state=quarantined` filter for dead-lettered instances):

![Instance list](../images/diag-list.png)

And per-instance history inspection:

![Instance details](../images/diag-details.png)

The detail page also offers **Cancel**, **Terminate**, and **Remove** actions (POST, with confirmation). Terminate requires a backend that implements `engine.WorkflowTerminator`.

If you need the raw JSON API instead, `diag.NewServeMux` exposes it under `/api/`.

### Same-origin protection for actions

State-changing UI actions are rejected unless the request is same-origin (`Origin`/`Referer` host matches `Host`). For a custom token/authorization check, use `diag/templ.NewServeMuxWithOptions` with an `ActionGuard`; `AllowCrossOriginActions` disables the default same-origin check only when an equivalent guard is in place.

Because both handlers return an `http.Handler`, wrap them with standard `net/http` middleware (this is *not* the workflow `middleware` package):

```go
func requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

mux.Handle("/diag/", http.StripPrefix("/diag", requireAuth(templ.NewServeMux(b))))
```

## JSON dashboard (control plane)

An optional JSON API for workflow inspection and actions plus durable-schedule management:

```go
b := postgres.NewWithDB(db, postgres.WithApplyMigrations(false))
c := client.New(b)

mux := http.NewServeMux()
mux.Handle("/dashboard/", http.StripPrefix("/dashboard",
    requireAuth(dashboard.NewServeMux(dashboard.Options{
        Reader:    b,             // backend implements dashboard.Reader directly
        Client:    c,             // *client.Client implements WorkflowControl
        Scheduler: c.Schedules(), // optional; schedule routes return 501 when nil
        Registry:  w.Registry(),  // optional; in-process registry listing
        QueueControl: w,          // optional; *worker.Worker
        // Auth: requireAuth,     // optional per-handler wrapper
        // MaxBodyBytes: 1 << 20, // default 1 MiB
        // PageSize: 50,          // default 50, max 200
        // StatsCacheTTL: 2*time.Second, // default 2s; negative disables
    }))))
```

Selected routes:

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/stats` | backend stats (cached for `StatsCacheTTL`) |
| GET | `/api/instances` | list instances; `state` (`active/continued/finished/failed/quarantined`), `queue`, `name`, `failed`, `quarantined`, `meta.<key>=<value>` |
| POST | `/api/instances` | create an instance: `{name, instance_id?, queue?, input?}` |
| GET | `/api/instances/{id}/{exec}` | instance ref + input/result/error; `?history=true` for a bounded history page |
| POST | `/api/instances/{id}/{exec}/signal` | `{name, input?}` |
| POST | `/api/instances/{id}/{exec}/cancel` | request cancellation |
| POST | `/api/instances/{id}/{exec}/terminate` | `{reason?}` force-stop |
| POST | `/api/instances/{id}/{exec}/remove` | delete a terminal instance |
| GET/POST | `/api/schedules` | list / create durable schedules |
| POST | `/api/schedules/{id}/pause` \| `/resume` \| `/trigger` | schedule actions |
| GET/PUT/DELETE | `/api/queues/{queue}/rate-limit` | queue admission controls (needs `QueueControl`) |

The full route table and behavior details are in the [dashboard internals reference](../internals/dashboard.md).

### Exposure notes

- No built-in CORS; use `Options.Auth` to wrap every handler or mount behind your gateway. When `Auth` is nil, mounting logs a one-time warning.
- State-changing requests are same-origin by default; an `Origin`/`Referer` naming another host is rejected with 403, and bodies must use `Content-Type: application/json`.
- Set `Options.ActionGuard` for a CSRF token or extra authorization; set `Options.AllowCrossOriginActions` only together with an equivalent guard.
- Errors map to `400` (validation), `404` (missing), `409` (duplicate/stale), `501` (capability not configured), `413` (body too large).

## Related

- [Workers & Queues](workers-queues.md) — queue pause/resume via the dashboard
- [Durable Scheduler](scheduler.md) — schedule management via the dashboard
- [Quarantine](quarantine.md) — the `?state=quarantined` filter
- Full reference: [dashboard internals](../internals/dashboard.md)
