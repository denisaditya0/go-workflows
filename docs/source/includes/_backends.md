# Backends

This repository provides a single backend implementation backed by **PostgreSQL**. The backend accepts the following common options:

- `WithStickyTimeout(timeout time.Duration)` - Set the timeout for sticky tasks. Defaults to 30 seconds
- `WithWorkflowLockTimeout(timeout time.Duration)` - Set the timeout for workflow task locks. Defaults to 1 minute
- `WithActivityLockTimeout(timeout time.Duration)` - Set the timeout for activity task locks. Defaults to 2 minutes
- `WithLogger(logger *slog.Logger)` - Set the logger implementation
- `WithWorkerName(name string)` - Set the worker name recorded on workflow instances. Defaults to `"worker-"` + a generated ID
- `WithMaxHistorySize(size int64)` - Set the maximum size of a workflow history. A workflow that exceeds it is failed. Defaults to `10000`
- `WithMetrics(client metrics.Client)` - Set the metrics client
- `WithConverter(converter converter.Converter)` - Provide a custom `Converter` implementation
- `WithContextPropagator(prop workflow.ContextPropagator)` - Adds a custom context propagator
- `WithRemoveContinuedAsNewInstances()` - Immediately removes workflow instances that complete using ContinueAsNew, including their history. ContinueAsNew allows workflows to restart with new parameters while preserving the same instance ID. By default, such instances are retained according to the configured retention policy. Use this option to prevent storage bloat in workflows that frequently use ContinueAsNew.


## PostgreSQL

```go
func NewPostgresBackend(host string, port int, user, password, database string, opts ...option)
```

Create a new PostgreSQL backend instance with `NewPostgresBackend`.

### Using an Existing Connection

```go
func NewPostgresBackendWithDB(db *sql.DB, opts ...option)
```

If you already have a `*sql.DB` connection, you can use `NewPostgresBackendWithDB` to create a backend that uses your existing connection. When using this constructor:

- The backend will **not** close the database connection when `Close()` is called
- Migrations are **disabled by default** - use `WithApplyMigrations(true)` to enable them

```go
db, _ := sql.Open("pgx", "host=localhost port=5432 user=myuser password=mypass dbname=mydb sslmode=disable")

backend := postgres.NewPostgresBackendWithDB(db, postgres.WithApplyMigrations(true))
```

### Options

- `WithPostgresOptions(f func(db *sql.DB))` - Apply custom options to the PostgreSQL database connection
- `WithApplyMigrations(applyMigrations bool)` - Set whether migrations should be applied on startup. Defaults to `true` for `NewPostgresBackend`, `false` for `NewPostgresBackendWithDB`
- `WithSchema(schema string)` - Target a specific Postgres schema for all tables instead of the role's default (normally `public`). The schema name must be a valid unquoted identifier; it is created if missing, and `search_path` is pinned to it for both migrations and runtime queries. When using `NewPostgresBackendWithDB`, ensure the provided connection's `search_path` includes the schema (or set it via the DSN).
- `WithSSLMode(mode string)` - The `sslmode` used when building the DSN: `disable`, `allow`, `prefer`, `require`, `verify-ca`, or `verify-full`. Defaults to `prefer` (try TLS, fall back to non-TLS — the libpq standard default). Use `disable` for plaintext-only connections, or `verify-full` together with a CA for full certificate verification.
- `WithBackendOptions(opts ...backend.BackendOption)` - Apply generic backend options
- Useful generic options via `WithBackendOptions`:
  - `WithMaxPayloadSize(bytes int64)` — reject any single serialized payload (workflow/activity inputs, results, signals) larger than `bytes`, on write and on decode. Defaults to 1 MiB; `0` disables the check.
  - `WithRetentionPeriod(d)` / `WithRetentionCleanInterval(d)` — a worker periodically
    removes terminal instances older than `d` (see the guide).
  - `WithTaskNotifications()` — PostgreSQL `LISTEN/NOTIFY` wakeups (opt-in; workers
    auto-enable poll backoff when active).
  - `WithMaxWorkflowTaskAttempts(n)` — quarantine after `n` failed task executions
    (`0` = disabled).
  - Also: `WithLogger`, `WithMetrics`, `WithConverter`, `WithContextPropagator`,
    `WithStickyTimeout`, `WithWorkflowLockTimeout`, `WithActivityLockTimeout`,
    `WithMaxHistorySize`, `WithMaxHistoryBytes`, `WithWorkerName`, `WithRemoveContinuedAsNewInstances`.


### Schema

See `backend/postgres/db/migrations` for the schema and migrations. Main tables:

- `instances` - Tracks workflow instances. Functions as instance queue joined with `pending_events`
- `pending_events` - Pending events for workflow instances
- `history` - History for workflow instances
- `activities` - Queue of pending activities
- `attributes` - Payloads of events
- `schedules` - Durable cron/interval triggers read by the scheduler (`backend.ScheduleStore`)

Lifecycle columns on `instances`: promoted `workflow_name` / `input` / `result` / `error`,
`previous_execution_id` (ContinueAsNew lineage), and the quarantine counters
`task_failure_count` / `task_rescue_count` plus the `quarantined` flag. `metadata` is
`jsonb` with a GIN index (migration `000012`) backing containment filters
(`client.ListWorkflowInstances` / `backend.InstanceFilter.Metadata`). Migration `000011`
adds `pg_notify` triggers on `pending_events` and `activities` used by opt-in task
notifications; `000007` indexes the paginated instance list. `000013` adds the
batch-claim/stats indexes (`idx_instances_claim`, `idx_activities_claim`,
`idx_activities_queue`) plus an optional `pg_trgm` index for workflow-name search
(created only when the extension is available).

The PostgreSQL backend also implements `backend.ScheduleStore`, which the `scheduler` package uses to persist and claim schedules. Backends that do not implement it cannot host a scheduler.


## Custom implementation

To provide a custom backend, implement the `backend.Backend` interface defined in `backend/backend.go`.
