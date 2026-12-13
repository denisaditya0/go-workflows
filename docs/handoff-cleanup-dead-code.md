# HANDOFF: Dead/Leftover Code Cleanup — `D:\Work\XL\develop\go-workflows`

## Context
- Go module `github.com/denisaditya0/go-workflows`, a fork of `github.com/cschleiden/go-workflows` (upstream: Christopher Schleiden, MIT — LICENSE attribution must stay).
- Postgres-only backend (upstream's mysql/sqlite/redis/tracing/OTel were removed in fork commit `dd3d91f "Rename module and remove OpenTelemetry"`).
- Full audit already completed (read-only): `go list` reverse-import graph, `deadcode -test`, `golangci-lint unused` (= 0 issues → NO dead unexported code exists), full-repo symbol index over 357 .go files, manual grep verification, `git ls-files`/`check-ignore`.
- **This is a cleanup task, not a re-audit.** Do not re-scan; execute the items below. Confirm with the user which groups to apply before large deletions.

## Repo facts / gotchas
- CI file is `.github/workflows/ci.yml` (NOT `go.yml`). Analyzer is a **separate module** at `analyzer/` with its own go.mod; custom lint plugin is built via `make custom-gcl` → `golangci-lint custom` (NOT `analyzer/plugin/plugin.go`, which does not exist).
- `golangci-lint` full config fails until the plugin is built (`plugin "goworkflows" not found`). `staticcheck` CLI is incompatible with Go 1.27 toolchain — use `golangci-lint run` or `deadcode` instead.
- Working tree is currently **clean**. Local ignored artifacts exist (`web.exe`, `custom-gcl.exe`, `dummyworker.exe`, `.pgtest/` 238 MB, `pg.bat`, `.env`) — leave them alone.
- Validation after changes: `go build -v ./...`, `go test -short -timeout 120s -race -count 1 ./...` (1 known non-critical failure in tester), `make lint` (if plugin builds), `gofmt -s -l .` must be empty.

## GROUP 1 — Committed artifacts (HIGH priority, zero risk)
1. `web` at repo root: **25.1 MB ELF binary** (build output of `samples/web`), accidentally committed in `1ba4bc9`. Remove from git index (`git rm --cached web` or `git rm web`) and add `/web` to `.gitignore` (it already has `/web.exe`).
2. `.vscode/launch.json`: broken pre-fork configs — backend picker offers `mysql/sqlite/redis/memory` (don't exist) and passes `-backend` flags no sample defines. Fix or delete.
3. `.vscode/settings.json:20`: `"Lua.diagnostics.globals": ["KEYS","ARGV","redis","cjson"]` — foreign-project leftover (no Lua, no Redis here). Delete that line.

## GROUP 2 — Stale docs/config referencing pre-fork reality (HIGH confidence, all verified)
| Location | Stale reference | Fix |
|---|---|---|
| `AGENTS.md:166` | `tools.go` listed as build file | Remove (go.mod uses `tool` directive) |
| `AGENTS.md:167,199,234` | `.github/workflows/go.yml` ×3 | → `.github/workflows/ci.yml` |
| `AGENTS.md:203` | `go build -tags analyzerplugin -buildmode=plugin analyzer/plugin/plugin.go` | → `make custom-gcl` flow |
| `DEVELOPMENT.md:34` (file's last line) | same stale analyzer plugin command | → `make custom-gcl`; note doc ends mid-thought |
| `docs/architecture.md:17,165,186` | `internal/worker` | → `internal/workerengine` |
| `docs/architecture.md:188,337` | `internal/activity.Executor` | → `internal/activityengine` |
| `docs/developer-guide.md:13,24,49` | `internal/tracing`, `internal/propagators` | tracing removed with OTel; propagators → `internal/contextvalue` |
| `docs/executor-cache-split-design.md:89` | `samples/tracing` | sample removed in fork |
| `docs/source/includes/_guide.md:609,663` | `workflow.Default(ctx, ...)` example | signature mismatch vs real `Default(handler func(Context))` — fix example or drop |
DO NOT touch: `LICENSE`, README fork notice, `docs/background.md` upstream links, `docs/decisions.md` historical migration entries, `go.sum` OTel/mysql entries (transitive via golang-migrate).

## GROUP 3 — Dead exported symbols (zero call sites; verified by `deadcode -test` + grep)
**These are public API — deleting is an API break. Options per item: delete, or keep and add a sample/test that uses them. Confirm intent with user.**

- `workflow/`: `NewChannel`, `NewBufferedChannel` (channel.go:28,33); `NewError`, `NewPermanentError`, `CanRetry` (errors.go:11,16,21); `Send`, `Default` (select.go:26,31).
- `diag/` — entire JSON-API subtree dead (`diag/diag.go` + `diag/history.go` have no Go caller; the LIVE mux is `diag/templ.NewServeMux`): `NewServeMux` (diag.go:46), `NewServeMuxWithOptions` (:51), `Options` (:29), `clampHistoryLimit` (:14), `HistoryPage` (history.go:13). Keep `diag/tree.go` (used by `backend/postgres/diagnostics.go:215`).
- `backend/postgres/options.go`: `WithSSLMode` (:64), `WithMaxOpenConns` (:95), `WithMaxIdleConns` (:103), `WithConnMaxLifetime` (:112), `WithConnMaxIdleTime` (:120).
- `backend/`: `RemoveFinishedBatchSize` (removal.go:24), `WithMaxHistoryBytes` (options.go:176), `NewMockBackend` (mock_Backend.go:376 — mockery ctor, unused; consider regenerating mock too).
- `chain/hook.go`: ALL 5 option constructors dead — `WithClientOptions` (:40), `WithLogger` (:47), `WithRetry` (:57), `WithWorkers` (:69), `WithQueueSize` (:80). (Documented in docs/chains.md:102,111,132 — sync docs if removed.) `NewHook`/`Rules` are used — keep.
- `tester/options.go`: `WithConverter` (:30), `WithMaxHistorySize` (:54), `WithMaxHistoryBytes` (:61), `WithSingleWorkerMode` (:67); plus `ActivityMock()` (tester.go:90 iface, :282 impl) — zero call sites, only a commented-out test at tester_test.go:86.
- `worker/workflow_orchestrator.go`: methods `WaitForWorkflowInstance` (:73), `SignalWorkflow` (:81), `RemoveWorkflowInstance` (:96) — never called (`CreateWorkflowInstance`, `Start`, `WaitForCompletion`, `Register*` ARE used by samples/orchestrator — keep).
- `internal/contextvalue/registry.go:14`: `GetRegistry` dead (sibling `WithRegistry` is used).
- `internal/common/log/fields.go` — 7 dead constants: `ErrorKey` (:6), `ContinuedExecutionIDKey` (:13), `NewEventsKey` (:32), `DurationKey` (:35), `NowKey` (:38), `TraceIDKey` (:47), `SpanIDKey` (:48). (~15 other field consts are used — keep.)
- `samples/serve.go:42`: `Shutdown`; `samples/dummyworker/runtime.go:34`: `StatusReady`.

## GROUP 4 — Decisions needed (do NOT delete without explicit user choice)
- **`activitytester/`** (2 files, 32 lines): only package in repo with ZERO importers (prod, test, or sample). But documented public API (`_guide.md:711-719`). Either wire into a sample/test or remove.
- **`dashboard/`**: only consumer is `samples/basic`; overlaps `diag/` views. Documented as intentionally optional (`docs/architecture.md:22`, release note v1.16.0). Default: KEEP.
- Test-only exported API (normal for a lib, default KEEP): `backend.WithStickyTimeout/WithMaxWorkflowTaskAttempts/WithTaskNotifications/With*LockTimeout`, `postgres.WithSchema/WithApplyMigrations/NewPostgresBackendWithDB`, `diag.WithMaxNodes/WithMaxHistoryPerNode`, `workflow.WithCancelCause/Cause/Replaying`, `tester.WithTestTimeout/WithInitialTime`, `chain.Unregister`, `middleware.HookBase/MiddlewareBase`, `core.Max*Length`, `worker.Default*`, `internal.sync.DeadlockDetection`.

## GROUP 5 — Minor
- `samples/scale/workflow.go` declares `package simple_split_worker` (copy-paste from samples/simple-split-worker) — rename to correct package name.
- Keep as-is: `scheduler/gen_cron_golden.go` (`//go:build ignore`, intentional generator), `analyzer/testdata/**` (used by analysistest), `backend/mock_Backend.go` (used by 98 refs in tests), `docs/build.sh`/`serve.sh`.

## Out of scope / confirmed NOT dead
False positives already ruled out (do not "fix"): `internal.NewActivityWorker/NewWorkflowWorker` (import alias `internal`), `im.NewTimer`, `executor.WorkflowHistoryProvider` (alias `executorapi`), `diagtempl.NewServeMux` (alias), `analyzer.GetLoadMode/AFact` (plugin interface, called reflectively), `workflow/executor/cache.go` vs `workflow/executor/cache/` (interface + impl, both used), `chain/` (built on middleware, not a duplicate), `internal/metrics` vs `backend/metrics` (complementary).

## Deliverable
Report which groups were applied, list every file changed, and run the validation commands above before finishing.
