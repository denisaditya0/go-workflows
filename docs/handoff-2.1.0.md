# Handoff: finish and ship v2.1.0 (SignalWithStart)

Snapshot written 2026-12-21, branch `v2`, HEAD `8f7af22` (`v2.0.1` is the latest release).
The v2.1.0 feature is **implemented but uncommitted** in the working tree. Nothing is lost;
the files are listed below.

## State right now

- `main` stays at v1.31.0 (v1 line). All v2 work lives on the `v2` branch.
- Tags: `v2.0.0`, `v2.0.1` (both on `v2`). `v2.0.1` is Latest.
- Module path is `github.com/denisaditya0/go-workflows/v2`; v2 tags carry `/v2`.
- `go.mod`/`go.sum` are **dirty from gopls/`GOFLAGS=-mod=mod`, not from the feature**: revert
  them, never commit them.
- The latest full `./...` run failed only `Test_PostgresBackend_SignalWithStart_Concurrent`
  at the default 30s statement timeout under parallel package load. That test now uses a
  2m QueryTimeout, and the full `postgres` package is green with `-race` in isolation
  (519s). Re-run the full suite before committing.

Uncommitted feature files (new unless marked M):

```
M client/client.go
M postgres/instances.go
M postgres/workflow_tasks.go
M internal/backendtest/e2e.go
M docs/source/includes/_guide.md
M docs/decisions.md
  client/signal_with_start.go
  client/signal_with_start_test.go
  engine/signal_with_start.go
  middleware/signal_with_start.go
  middleware/signal_with_start_test.go
  postgres/signal_with_start.go
  postgres/signal_with_start_test.go
  postgres/signal_with_start_concurrency_test.go
  internal/backendtest/e2e_signal_with_start.go
  docs/handoff-2.1.0.md   (this file)
```

`engine/nouns.go` + `engine/nouns_test.go` are already committed (v2.0.1 fix). Do not re-add.

## What v2.1.0 adds

- `client.SignalWithStart(ctx, options, wf, args, signalName, signalArg)` and
  `SignalWithStartWithInputs(...)`: one atomic backend call that either
  - signals the instance's **active** execution (no new run), or
  - creates a new execution with the signal queued behind its start event (no active run).
  Returns the execution that received the signal.
- `engine.WorkflowSignalWithStarter` optional capability:
  `SignalWithStart(ctx, instance, startEvent, signalEvent) (*WorkflowInstance, created bool, err error)`.
  Postgres implements it. Backends that don't return `client.ErrSignalWithStartNotSupported`
  (no silent non-atomic create-then-signal fallback).
- `middleware.SignalWithStartMiddleware` optional hook + `Middlewares.SignalWithStart`.
  `middleware.Middleware` did **not** grow, so existing middleware is unaffected.
  `SignalWithStartParams.Created/Target` are set by the client after the backend call.
- `createInstance` now uses `INSERT ... ON CONFLICT DO NOTHING` and returns `(created bool, err error)`;
  conflicts surface as `engine.ErrInstanceAlreadyExists` without aborting the transaction.
  This also makes concurrent creates deterministic (previously a raw unique violation could leak).
- Pending signal cap is enforced for the signal-only path under the instance row lock.
- Metric `engine/metrics/keys.WorkflowInstanceCreated` is emitted only when a new execution is created.
- No schema migrations, no change to existing create/signal behavior.

Design rationale is recorded in `docs/decisions.md` ("SignalWithStart: an atomic capability").
Guide section is `docs/source/includes/_guide.md` -> "Starting a workflow with a signal".

## Finish checklist

Run from `D:\Work\XL\develop\go-workflows` (PowerShell; `make` is unusable on Windows).

1. **Restore mod files and confirm tree**
   ```powershell
   git checkout -- go.mod go.sum
   git status --porcelain
   ```
2. **Validate** (Postgres container must be up; see Environment)
   ```powershell
   gofmt -s -l .                              # expect no output
   go build ./...
   go vet ./...
   golangci-lint run --timeout=5m             # expect: 0 issues
   go test -short -timeout 300s -race -count 1 ./...
   go test -p 1 -timeout 900s -race -count 1 ./... # needs Postgres; ~10 min, serialized
   ```
   Targeted feature tests:
   ```powershell
   go test -short -count 1 ./client/ ./middleware/ ./engine/
   go test -count 1 -run 'SignalWithStart' ./postgres/ -v
   go test -count 1 -run 'TestPostgresBackendE2E/SignalWithStart' ./postgres/ -v
   ```
   Analyzer (separate module; CI job):
   ```powershell
   cd analyzer
   $null = go build -o ../goworkflows.exe ./cmd/goworkflows
   cd ..
   $pkgs = go list ./... | Where-Object { $_ -notmatch '/internal/backendtest' -and $_ -notmatch '/samples/retries' }
   .\goworkflows.exe @pkgs                       # expect exit 0
   Remove-Item .\goworkflows.exe
   ```
3. **Commit the feature** (one commit; keep mod files out)
   ```powershell
   git checkout -- go.mod go.sum
   git add -A
   git reset -q -- go.mod go.sum
   $msg = @'
   feat: atomic SignalWithStart

   client.SignalWithStart and SignalWithStartWithInputs deliver a signal and
   start a workflow in one backend operation: the active execution is signaled
   when one exists, otherwise a new execution is created with the signal queued
   behind its start event.

   The capability is optional (engine.WorkflowSignalWithStarter), so the public
   Backend interface and custom backends are unaffected; backends without it
   return client.ErrSignalWithStartNotSupported instead of falling back to a
   non-atomic two-step. Postgres implements it.

   Middleware coverage is an optional SignalWithStartMiddleware hook, so the
   Middleware interface does not grow. createInstance now uses INSERT ... ON
   CONFLICT DO NOTHING so a concurrent create can fall through to the signal
   path without an aborted transaction; conflicts still surface as
   engine.ErrInstanceAlreadyExists.

   Tests: e2e with and without the executor cache, concurrent callers (one
   create, all signals delivered), pending-signal cap, client validation and
   metrics, and the optional middleware chain. No schema migrations.
   '@
   $msg | Set-Content -Encoding utf8 "$env:TEMP\commit-v2.1.0.txt"
   git commit -F "$env:TEMP\commit-v2.1.0.txt"
   ```
   (`feat:` keeps the generated notes in Added; v2.1.0 is additive.)
4. **Release notes** (scaffold from the last tag, then fill; note the quoting)
   ```powershell
   go run ./scripts/releasenotes -tag 'v2.1.0'
   ```
   The scaffold range starts at `v2.0.1`, so it should list the feature commit(s). Fill
   `docs/release-notes/v2.1.0.md` using the v1.31.0 template style: one line per entry,
   every entry ends with a linked commit hash. Suggested content:
   - Intro: atomic SignalWithStart; no schema/behavior change to create/signal.
   - Added: `client.SignalWithStart`/`WithInputs`; `engine.WorkflowSignalWithStarter` (Postgres);
     `middleware.SignalWithStartMiddleware` optional hook.
   - Changed: `createInstance` conflict-safe (`ON CONFLICT DO NOTHING`); created metric only on
     a real create; active-instance signal path enforces the pending cap.
   - Internal: tests (e2e cache/no-cache, concurrency, cap, client/middleware); docs/decisions.
   - Upgrade notes: no action for Postgres users; custom backends implement the capability;
     custom middleware can opt into the hook.
   Commit only the notes:
   ```powershell
   git add docs/release-notes/v2.1.0.md
   git commit -m "docs: v2.1.0 release notes"
   ```
5. **Push and watch CI**
   ```powershell
   $env:GIT_TERMINAL_PROMPT = '0'
   git push origin v2
   Start-Sleep 3
   gh run list --branch v2 --limit 5 --json databaseId,headSha,status --jq '.[] | "\(.databaseId) \(.headSha[0:7]) \(.status)"'
   gh run watch <run-id> --exit-status --interval 20   # requires all 5 jobs green
   ```
   Jobs: Lint, Build & Test, Vulnerability, Workflow Analyzer Tests, Postgres Backend Tests.
6. **Tag and release** (tag the notes commit, not the feature commit)
   ```powershell
   git tag -a v2.1.0 -m "v2.1.0"
   git push origin v2.1.0
   gh release create v2.1.0 --title "v2.1.0" --notes-file docs/release-notes/v2.1.0.md --verify-tag --latest
   gh release list --limit 3                     # v2.1.0 must be Latest
   $d = Join-Path $env:TEMP 'v210check'; New-Item -ItemType Directory $d | Out-Null
   Set-Location $d; go mod init check; $env:GOPROXY='direct'
   go mod download github.com/denisaditya0/go-workflows/v2@v2.1.0
   Set-Location D:\Work\XL\develop\go-workflows; Remove-Item -Recurse -Force $d
   ```

Do **not** move/re-create `v2.0.1` (already published) and do not commit `go.mod`/`go.sum`
churn.

## Environment and pitfalls

- Working dir: `D:\Work\XL\develop\go-workflows`; branch `v2` (do not merge v2 into `main`;
  `main` is the v1 line).
- Postgres for the full suite: WSL Docker container `gw-pg-fresh`
  (`wsl -e docker ps`). `.env` has `POSTGRES_USER=root`/`POSTGRES_PASSWORD=root`,
  host `localhost:5432`. Stop with `wsl -e docker stop gw-pg-fresh` when done.
  Without it, the short suite still passes; the Postgres package skips.
- `GOFLAGS` is globally `-mod=mod` (user Go env) and several `gopls` processes are running;
  they keep rewriting `go.mod`/`go.sum` (adding a v1 `github.com/denisaditya0/go-workflows`
  requirement). This is **environment noise**: `git checkout -- go.mod go.sum` before every
  commit. CI and `-mod=readonly` are unaffected. Do not try to "fix" it in the repo.
- Windows file locks ("user-mapped section open") can make bulk writes/goimports fail; retry
  the operation.
- Lint is stock golangci-lint v2.16.0 (`.golangci.yml`, local-prefixes `/v2`); the custom
  `goworkflows` plugin path was retired. `make lint` equals `golangci-lint run`.
- PowerShell: quote semver flags (`-tag 'v2.1.0'`), otherwise `v2.1.0` is parsed as `v2`.
  Git pushes: `gh auth setup-git` is already configured; keep `GIT_TERMINAL_PROMPT=0`.
- `internal/backendtest` package name is `test` (imported as `test` in `postgres`), not
  `backendtest`.
- The analyzer is a separate Go module under `analyzer/`; build its binary from that directory.
- E2E tests run twice (with and without the executor cache) via
  `postgres.TestPostgresBackendE2E`.
- Known known: `tester/tester_timers_test.go` has a historically flaky test; not related.

## If the feature needs changes

- Active-execution resolution is `resolveActiveExecution` (locks the row). The signal path must
  hold that lock before `enforcePendingSignalCap` and the insert.
- `createInstance` returns `(false, engine.ErrInstanceAlreadyExists)` on conflict; callers must
  not treat that as a transaction abort (it is not, thanks to `ON CONFLICT DO NOTHING`).
- `insertPendingEvents` order is preserved by the pending `id` serial; keep start before signal.
- The e2e suite lives in `internal/backendtest/e2e_signal_with_start.go` and is appended in
  `e2e.go` beside the other groups.

## After v2.1.0 (candidate next work)

Product features (additive, v2.x):
- workflow `Query` (read-only state; large design; decide interaction model first),
- batch control-plane helpers (signal/cancel/terminate/remove over many instances),
- Prometheus exporter (deferred; metric contract already documented in `docs/metrics.md`).

Reliability (additive):
- bound delivered signal channels (`internal/workflowstate/signalchannels.go` is unbounded),
- reduce the registry global lock, revisit batch claim defaults, add queue-depth/lag to stats.

Semver note: the package removals deferred from v2.0.0 (`registry` internalization, `activity`
merge, `dashboard`+`diag` console, `workflow/executor` shrink) are **v3** changes. For 2.x they can
only be additive aliases/deprecations.

## Trigger prompt for the next agent

> Work in `D:\Work\XL\develop\go-workflows` on branch `v2`. Read
> `docs/handoff-2.1.0.md` first. Finish shipping v2.1.0: restore `go.mod`/`go.sum`, validate
> (build, vet, gofmt, lint, short + full Postgres suite, analyzer), commit the uncommitted
> SignalWithStart feature exactly as listed (never commit mod churn), write and commit the
> release notes, push `v2`, wait for all CI jobs, then tag `v2.1.0` on the notes commit and
> create the GitHub release (Latest). Do not touch the `v2.0.1` tag. Report the CI run, tag
> commit, and release URL.
