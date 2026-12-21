# Package flow

The package graph is part of the design. This page is the map; `internal/archtest`
enforces it, so a change that reaches the wrong way fails `go test ./...` instead
of being found in the next audit.

## The 60-second model

This is a long-running orchestration engine, not a request/response app. The flow
is a loop (`poll -> claim -> execute -> commit -> notify`), so the shape is ports
and adapters rather than MVC:

```
nouns      engine/core   (re-exported by engine)
contracts  engine · propagation · registry · middleware · workflow/executor
surfaces   client (writes) · worker (runs) · workflow + activity (authoring) · tester
adapters   postgres · dashboard · diag · middleware/chain
tooling    samples · bench
fenced     internal/*  (engines, kernels, state, the backend e2e harness)
```

Three rules hold it together:

1. **Dependencies point toward the nouns.** Adapters sit at the edges; nothing
   reaches up into a surface.
2. **Writes and runs meet only at the backend.** `client` and `worker` never call
   each other; signals and timers are rows, not calls.
3. **`internal` is a fence, not a layer.** Engines stay behind it; `postgres` is
   public because you choose it, not because it is a surface.

## Public roles

"Public" means "outside `internal/`", but not every public package is a surface you
program against. The distinction is a change policy, not just documentation:

| Role | Packages | Why it is public | Consumers |
|---|---|---|---|
| **Surface** | `client`, `worker`, `workflow`, `activity`, `tester` | entry points and the authoring/test DSL | apps, samples |
| **Vocabulary** | `engine/core` | nouns that appear in every signature (`Queue`, `WorkflowInstance`, `Metadata`, state, limits); `engine` re-exports them | engine, workflow, client, worker, tester, adapters |
| **Contract** | `engine` (+ `engine/history`, `engine/payload`, `engine/converter`, `engine/metrics`, `engine/metrics/keys`), `middleware`, `propagation`, `registry`, `workflow/executor` | interfaces and types that let surfaces compose without importing each other; the implementable ports | client, worker, engines, postgres, adapters |
| **Adapter / presentation** | `postgres`, `middleware/chain`, `dashboard`, `diag` (+ `diag/templ`) | a feature or harness you choose, not the engine | apps, tests |
| **Tooling** | `samples`, `bench` (`analyzer` is a separate module) | runnable examples and CI helpers | humans, CI |
| **Fenced** | `internal/*` (including `internal/backendtest`) | implementation details | module only |

Consequences:

- `engine/core` is a **leaf**: the port imports `engine/history`, and history
  imports the nouns. Merging them into one package would be an import cycle, so
  the nouns stay in `engine/core` and `engine` aliases the full set. Callers can
  name everything a `Backend` signature needs as `engine.Queue`,
  `engine.WorkflowInstance`, and so on.
- `engine` is the storage/queue **port**. If it lived under `internal/`, no one
  could implement a backend or even name the parameter of `client.New`.
- The role sets the change policy: surfaces and adapters take normal semver;
  vocabulary and contracts change additively; a type that is public only because it
  leaked into a signature is still a contract until that signature moves.
- `internal/archtest` fails when a top-level package has no role here, so a new
  helper package cannot become public API by accident.

## The layers

```
row 6  apps / samples                    samples/*
row 5  extensions & presentation         middleware/chain   diag     dashboard
row 4  planes                            client             worker
row 3  seam                              middleware  (Middleware, Hooks)
row 2  execution engines                 internal/workerengine, internal/activityengine,
                                         internal/workflowengine, internal/schedulerengine,
                                         workflow/executor (public contract)
row 1  infrastructure                    engine (+ history, payload, converter, metrics)
                                         postgres (the shipped adapter)
row 0  nouns and DSL                     engine/core        workflow
```

- `engine/core` — nouns: `Queue`, `WorkflowInstance`, state, limits/validation.
- `engine` — the persistence and task-queue contract, plus optional capability
  interfaces (claim, paging, terminate, schedules, maintenance, visibility). It
  re-exports the nouns.
- `workflow` — what users write: activities, futures, timers, signals, subworkflows.
- `internal/*` — deterministic replay, claim/execute loops, schedule firing, the
  shared kernels (`internal/pollwait`, `internal/backoff`), and the backend e2e
  harness (`internal/backendtest`).
- `client` — control-plane writes and schedule definitions; `worker` — pulls work
  and runs it.
- `postgres` — the storage adapter (`postgres.New` / `NewWithDB`).
- `middleware/chain`, `diag`, `dashboard` — extensions and presentation only.

## The rules

1. **Imports point down only.** A package may import the rows below it, never above.
2. **Extensions may use the control plane.** `middleware/chain` may import `client`;
   the planes may not import extensions.
3. **The seam sits between rows 3 and 1.** `middleware` may import `engine` and
   `workflow/executor`; it may not import `client`, `worker`, or presentation.
4. **Hooks are an inversion, not an edge.** `middleware` defines the interface,
   `internal/workerengine` invokes it, `middleware/chain`/user code implements it.
   There is no compile-time edge from the seam to the implementation.
5. **Nothing outside `internal/` imports `internal/`.**
6. **Nothing imports presentation.** `diag` and `dashboard` are leaves.
7. **`engine/core` imports nothing above it**, and `postgres` is an adapter: it may
   use `engine`, but not `client`, `worker`, or presentation.

## Where does a change go?

| The thing you are adding | Home |
|---|---|
| A new noun shared across layers (ID, queue, state, validation) | `engine/core` (alias it in `engine`) |
| A persistence call, task type, or capability interface | `engine` (+ `postgres`) |
| A user-facing workflow/activity primitive | `workflow` (activity helpers stay in `activity`) |
| Deterministic replay, commands, command state | `internal/{workflowengine,command,workflowstate,sync}` |
| A claim/execute loop, admission, heartbeats, stuck handling | `internal/workerengine` |
| Schedule firing (cron, catch-up, overlap) | `internal/schedulerengine` |
| A control-plane write or read (create, signal, cancel, terminate, list, schedules) | `client` |
| Wiring planes together, option mapping, lifecycle | `worker` |
| A storage adapter | `postgres` (or a new adapter; implement `engine.Backend`) |
| An observability/tracing/tenancy adapter | `middleware` (seam) + wiring in `client`/`worker` |
| An event consumer (chains, audit streams) | a `middleware.Hook` implementation (`middleware/chain`) |
| An HTTP/JSON/HTML surface | `diag` or `dashboard` only |

## Current known violations

`internal/archtest` carries a ratchet. New edges fail immediately; an allowlisted
edge that disappears fails until its entry is deleted. The allowlist is currently
empty.

The propagator interface lives in `propagation` (a leaf imported by `engine` and
`workflow`) so `engine` can carry configured propagators without importing the
authoring API; `workflow.ContextPropagator` is an alias for it.

The noun leaf exists for the same reason: `engine/history` needs `Queue` and
`WorkflowMetadata`, while the port needs `history.Event`, so the nouns cannot live
in `engine` itself. `engine` re-exports them; the arch test forbids
`engine/core -> engine`.

## Sibling contracts

Where a behaviour has more than one implementation, this table names the contract
test that pins them together. It is generated by `internal/siblings`; regenerate
with `go run ./internal/siblings/gen` and `go test ./internal/siblings/` fails
when this block is stale.

<!-- BEGIN SIBLING MATRIX -->
| Contract | Implementation | Contract test |
|---|---|---|
| Package import boundaries | every package | `internal/archtest TestImportBoundaries` |
| Workflow task claim (batch CTE, limit 1) | Postgres backend | `postgres Test_PostgresBackend_ClaimParity` |
| Activity task claim (batch CTE, limit 1) | Postgres backend | `postgres Test_PostgresBackend_ActivityClaimParity` |
| Task outcome visible to middleware | workflow worker | `internal/workerengine TestWorkflowTaskWorker_MiddlewareShortCircuit` |
| Task outcome visible to middleware | activity worker | `internal/workerengine TestActivityTaskWorker_MiddlewareSeesFailure` |
| Client middleware coverage | create/cancel/signal/terminate/remove/remove-all | `client TestClient_Middleware*` |
| Idle wait and retry growth | task poll loops | `internal/pollwait + workerengine TestIdle*` |
| Idle wait and retry growth | schedule loop | `internal/schedulerengine NextDue tests` |
| Idle wait and retry growth | listener and chain retries | `internal/backoff + notify/middleware/chain tests` |
| Schedule firing | embedded worker loop | `internal/schedulerengine TestTickFiresClaimedSchedule` |
| Schedule firing | standalone loop | `worker TestNewSchedulerRequiresScheduleStore + schedulerengine integration` |
| Replay semantics (tester vs real worker) | tester and Postgres worker | `tester TestTesterMatchesWorkerHistory` |
| Automatic deletion | retention worker | `workerengine TestRetentionWorker*` |
| Automatic deletion | single and bulk removal | `postgres Test_PostgresBackend_RemoveDeletesAllInstanceRows` |
| Metrics key contract | all emitted keys | `engine/metrics/keys TestCatalogIsWellFormed` |
<!-- END SIBLING MATRIX -->

## Checking

```sh
go test ./internal/archtest/
```

The failure names the importer, the import, and `file:line`, so the fix starts at
the right place. When a new package is added, add its role to `docs/flow.md` and
to `topLevelRoles` in `internal/archtest/arch_test.go`; the test fails until both
are updated.
