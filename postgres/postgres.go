// Package postgres provides a PostgreSQL implementation of the engine.Backend
// interface defined in github.com/denisaditya0/go-workflows/backend.
//
// The implementation is split across several files within this package:
//   - postgres.go        constructors, lifecycle, migrations, shared helpers
//   - instances.go       workflow instance lifecycle (create/cancel/remove/signal/history/state)
//   - workflow_tasks.go  workflow task queue operations (get/complete/extend)
//   - activity_tasks.go  activity task queue operations (get/complete/extend/schedule)
//   - events.go          pending/history event persistence helpers
//   - diagnostics.go     engine.Visibility implementation
//   - stats.go           backend stats
package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed db/migrations/*.sql
var migrationsFS embed.FS

// postgresBackend implements engine.Backend backed by PostgreSQL.
var _ engine.Backend = (*postgresBackend)(nil)

// New returns a PostgreSQL-backed engine.Backend. It owns the connection pool,
// applies migrations unless disabled, and starts the task listener.
func New(host string, port int, user, password, database string, opts ...option) *Backend {
	options := &options{
		Options:         engine.ApplyOptions(),
		ApplyMigrations: true,
	}

	for _, opt := range opts {
		opt(options)
	}

	if err := options.validate(); err != nil {
		panic(err)
	}

	// Apply payload-size limits and other derived defaults after all options are set.
	options.Finalize()

	// Build a URL DSN so credentials and query values are escaped correctly
	// (a keyword DSN breaks on passwords containing spaces or quotes).
	dsnURL := &url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   "/" + database,
	}
	if password != "" {
		dsnURL.User = url.UserPassword(user, password)
	} else if user != "" {
		dsnURL.User = url.User(user)
	}
	q := dsnURL.Query()
	q.Set("sslmode", options.sslMode(host))
	if options.Schema != "" {
		// Applied per physical connection so it survives pool churn.
		q.Set("search_path", options.Schema)
	}
	dsnURL.RawQuery = q.Encode()
	dsn := dsnURL.String()

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		panic(err)
	}

	options.configurePool(db)

	b := &postgresBackend{
		dsn:            dsn,
		db:             db,
		workerName:     getWorkerName(options),
		options:        options,
		ownsConnection: true,
	}

	b.startListener()

	if options.ApplyMigrations {
		if err := b.Migrate(); err != nil {
			panic(err)
		}
	}

	return b
}

// NewWithDB creates a new Postgres backend using an existing database connection.
// NewWithDB returns a PostgreSQL-backed engine.Backend over a caller-owned
// pool.
//
// When using this constructor, the backend will not close the database connection when Close() is called.
// Migrations can still be applied using WithApplyMigrations(true) as Postgres does not require
// special connection settings for migrations.
func NewWithDB(db *sql.DB, opts ...option) *Backend {
	options := &options{
		Options:         engine.ApplyOptions(),
		ApplyMigrations: false,
	}

	for _, opt := range opts {
		opt(options)
	}

	if err := options.validate(); err != nil {
		panic(err)
	}

	// Apply payload-size limits and other derived defaults after all options are set.
	options.Finalize()

	b := &postgresBackend{
		dsn:            "",
		db:             db,
		workerName:     getWorkerName(options),
		options:        options,
		ownsConnection: false,
	}

	b.startListener()

	if options.ApplyMigrations {
		if err := b.Migrate(); err != nil {
			panic(err)
		}
	}

	return b
}

// Backend is the concrete PostgreSQL backend returned by New and NewWithDB.
type Backend = postgresBackend

type postgresBackend struct {
	dsn            string
	db             *sql.DB
	workerName     string
	options        *options
	ownsConnection bool

	notifyCtx    context.Context
	notifyCancel context.CancelFunc

	// readyMu guards readySubs: every TaskReady() call registers its own
	// subscriber channel, and the listener fans notifications out to all of
	// them. A single shared channel would let one poller (e.g. a workflow
	// poller) consume a notification meant for another worker type (e.g.
	// activities), leaving it to sleep out its backoff interval — up to 30s
	// with notifications enabled.
	readyMu   sync.Mutex
	readySubs []chan struct{}
}

// qctx bounds a backend operation when the caller did not supply a deadline.
// Callers with their own deadline (polls, health checks, retention) are left
// untouched, and QueryTimeout=0 restores the old unbounded behavior.
func (pb *postgresBackend) qctx(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	if pb.options.QueryTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, pb.options.QueryTimeout)
}

// MaxOpenConnections reports the pool's configured maximum open connections, or
// 0 when unlimited. It implements engine.PoolConfigReporter.
func (pb *postgresBackend) MaxOpenConnections() int {
	if pb.db == nil {
		return 0
	}

	return pb.db.Stats().MaxOpenConnections
}

func (pb *postgresBackend) Close() error {
	if pb.notifyCancel != nil {
		pb.notifyCancel()
	}
	if !pb.ownsConnection {
		return nil
	}
	return pb.db.Close()
}

// Migrate applies any pending database migrations.
//
// Schema preparation and migrations are bounded by Options.MigrationTimeout.
// Temporary database handles are always closed, including on error paths.
func (pb *postgresBackend) Migrate() error {
	timeout := pb.options.MigrationTimeout
	if timeout <= 0 {
		timeout = engine.DefaultMigrationTimeout
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var db *sql.DB
	var needsClose bool

	if pb.dsn != "" {
		var err error
		db, err = sql.Open("pgx", pb.dsn)
		if err != nil {
			return fmt.Errorf("opening schema database: %w", err)
		}
		needsClose = true
	} else {
		db = pb.db
		needsClose = false
	}

	if needsClose {
		// On a timeout the driver keeps migrating on this handle, so closing it is
		// also what aborts the run.
		defer db.Close()
	}

	// When a non-default schema is configured, ensure it exists and target it for
	// migrations (including the schema_migrations bookkeeping table). The schema
	// name is validated to be a safe identifier in the constructor.
	migrateConfig := &postgres.Config{}
	if pb.options.Schema != "" {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS "%s"`, pb.options.Schema)); err != nil {
			return fmt.Errorf("creating schema %q: %w", pb.options.Schema, err)
		}
		migrateConfig.SchemaName = pb.options.Schema
	}

	dbi, err := postgres.WithInstance(db, migrateConfig)
	if err != nil {
		return fmt.Errorf("creating migration instance: %w", err)
	}

	migrations, err := iofs.New(migrationsFS, "db/migrations")
	if err != nil {
		return fmt.Errorf("creating migration source: %w", err)
	}

	m, err := migrate.NewWithInstance("iofs", migrations, "postgres", dbi)
	if err != nil {
		return fmt.Errorf("creating migration: %w", err)
	}

	// golang-migrate's Up has no context. Run it in the background and stop
	// waiting at the deadline instead of blocking startup forever. For the
	// dsn-owned handle the deferred Close aborts the run; with a caller-owned
	// handle (NewWithDB) the run is abandoned to its handle.
	done := make(chan error, 1)
	go func() { done <- m.Up() }()

	select {
	case err := <-done:
		if err != nil && !errors.Is(err, migrate.ErrNoChange) {
			return fmt.Errorf("running migrations: %w", err)
		}
	case <-ctx.Done():
		return fmt.Errorf("running migrations: timed out after %s: %w", timeout, ctx.Err())
	}

	return nil
}

func (pb *postgresBackend) Metrics() metrics.Client {
	return pb.options.Metrics.WithTags(metrics.Tags{metrickeys.Backend: "postgres"})
}

func (pb *postgresBackend) Options() *engine.Options {
	return pb.options.Options
}

// getWorkerName returns the worker name from options, or generates a UUID-based name if not set.
func getWorkerName(options *options) string {
	if options.WorkerName != "" {
		return options.WorkerName
	}
	return fmt.Sprintf("worker-%v", uuid.New().String())
}

// pgPlaceholders builds a comma-separated list of pgx-style placeholders starting at a given index.
// Example: pgPlaceholders(3, 4) => "$3,$4,$5,$6"
func pgPlaceholders(start, count int) string {
	if count <= 0 {
		return ""
	}
	ph := make([]string, count)
	for i := 0; i < count; i++ {
		ph[i] = fmt.Sprintf("$%d", start+i)
	}
	return strings.Join(ph, ",")
}
