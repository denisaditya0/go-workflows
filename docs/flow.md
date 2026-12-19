# Package flow

The package graph is part of the design. This page is the map; `internal/archtest`
enforces it, so a change that reaches the wrong way fails `go test ./...` instead
of being found in the next audit.

## The layers

```
row 6  apps / samples                    samples/*
row 5  extensions & presentation         chain        diag     dashboard
row 4  planes                            client       worker   scheduler
row 3  seam                              middleware  (Middleware, Hooks)
row 2  execution engines                 internal/workerengine, internal/activityengine,
                                         internal/workflowengine, workflow/executor
row 1  infrastructure                    backend (+ postgres, history, payload, metadata,
                                         converter, metrics)
row 0  nouns and DSL                     core          workflow
```

- `core` — nouns: `Queue`, `WorkflowInstance`, state, limits/validation.
- `backend` — the persistence and task-queue contract, plus optional capability
  interfaces (claim, paging, terminate, schedules, maintenance, visibility).
- `workflow` — what users write: activities, futures, timers, signals, subworkflows.
- `internal/*` — deterministic replay and the claim/execute loops.
- `client` — control plane writes; `worker` — pulls work and runs it.
- `diag` / `dashboard` — presentation only.

## The rules

1. **Imports point down only.** A package may import the rows below it, never above.
2. **Extensions may use the control plane.** `chain` may import `client`; the
   planes may not import extensions.
3. **The seam sits between rows 3 and 1.** `middleware` may import `backend` and
   `workflow/executor`; it may not import `client`, `worker`, `scheduler`, or
   presentation.
4. **Hooks are an inversion, not an edge.** `middleware` defines the interface,
   `internal/workerengine` invokes it, `chain`/user code implements it. There is no
   compile-time edge from the seam to the implementation.
5. **Nothing outside `internal/` imports `internal/`.**
6. **Nothing imports presentation.** `diag` and `dashboard` are leaves.

## Where does a change go?

| The thing you are adding | Home |
|---|---|
| A new noun shared across layers (ID, queue, state, validation) | `core` |
| A persistence call, task type, or capability interface | `backend` (+ `backend/postgres`) |
| A user-facing workflow/activity primitive | `workflow` |
| Deterministic replay, commands, command state | `internal/{workflowengine,command,workflowstate,sync}` |
| A claim/execute loop, admission, heartbeats, stuck handling | `internal/workerengine` |
| Schedule firing (cron, catch-up, overlap) | `internal/schedulerengine` |
| A control-plane write or read (create, signal, cancel, terminate, list, schedules) | `client` |
| Wiring planes together, option mapping, lifecycle | `worker` |
| An observability/tracing/tenancy adapter | `middleware` (seam) + wiring in `client`/`worker` |
| An event consumer (chains, audit streams) | a `middleware.Hook` implementation (row 5) |
| An HTTP/JSON/HTML surface | `diag` or `dashboard` only |

## Current known violations

`internal/archtest` carries a ratchet: the edges below exist today and each entry
names the change that removes it. New edges fail immediately, and a listed edge
that disappears fails until its entry is deleted.

- `backend -> workflow`, `backend/postgres -> workflow` — replace `workflow.Queue`/
  `Instance` with the `core` aliases.
- `backend/postgres -> diag` — diagnostics implements `diag.Backend`.
- `client -> diag` — `client.ListWorkflowInstances` takes `diag.InstanceFilter`.
- `scheduler -> client` — the scheduler builds its own client instead of a `Starter`.
- `dashboard -> worker`, `dashboard -> scheduler` — runtime controls take concrete
  types instead of narrow interfaces.

## Checking

```sh
go test ./internal/archtest/
```

The failure names the importer, the import, and `file:line`, so the fix starts at
the right place. When a new package is added, add its row to the rules in
`internal/archtest/arch_test.go`.
