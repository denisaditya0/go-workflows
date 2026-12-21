package postgres

import (
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
)

type options struct {
	*backend.Options

	PostgresOptions func(db *sql.DB)

	// ApplyMigrations automatically applies database migrations on startup.
	ApplyMigrations bool

	// SSLMode is the libpq/pgx sslmode used when building the connection DSN.
	// Empty chooses a safe default by host: loopback (localhost, 127.0.0.1, ::1)
	// uses "prefer" so a local development database without TLS still connects;
	// any other host uses "require", so a remote connection is encrypted rather
	// than silently downgraded. Pass "disable" explicitly when the network path is
	// already protected (private network/VPN) or "verify-full" (with a CA) for full
	// certificate verification.
	SSLMode string

	// Schema is the Postgres schema to use for all tables. If empty, the role's
	// default search_path is used (normally "public"). When set, the schema is
	// created if missing and search_path is pinned to it for both migrations and
	// runtime queries.
	Schema string

	// Connection pool limits. A nil pointer applies the Default* bounds
	// (DefaultMaxOpenConns / DefaultMaxIdleConns). These apply only to backends
	// that own their connection (the DSN constructor); a caller-provided *sql.DB
	// configures its own pool.
	MaxOpenConns    *int
	MaxIdleConns    *int
	ConnMaxLifetime *time.Duration
	ConnMaxIdleTime *time.Duration
}

type option func(*options)

// validSchemaName allows standard unquoted Postgres identifiers only. Schema names
// cannot be passed as bind parameters, so they are validated and quoted when used
// in DDL / DSN to avoid injection.
var validSchemaName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// validSSLModes are the libpq sslmode values accepted by pgx. The mode is
// interpolated into the DSN string, so it must be validated against a fixed set.
var validSSLModes = map[string]struct{}{
	"disable":     {},
	"allow":       {},
	"prefer":      {},
	"require":     {},
	"verify-ca":   {},
	"verify-full": {},
}

// WithSSLMode sets the sslmode used when building the connection DSN.
// Supported values: disable, allow, prefer, require, verify-ca, verify-full.
// When unset, loopback hosts default to "prefer" (local servers often have no
// TLS) and remote hosts to "require", so a remote connection is never silently
// downgraded. Use "disable" only when the network path is already protected
// (private network/VPN), or "verify-full" (with a CA) for full verification.
func WithSSLMode(mode string) option {
	return func(o *options) {
		o.SSLMode = mode
	}
}

// WithSchema targets a specific Postgres schema for all tables (default: the
// role's search_path, normally "public"). The schema name must be a valid,
// unquoted Postgres identifier. The schema is created if it does not exist.
func WithSchema(schema string) option {
	return func(o *options) {
		o.Schema = schema
	}
}

// WithApplyMigrations automatically applies database migrations on startup.
func WithApplyMigrations(applyMigrations bool) option {
	return func(o *options) {
		o.ApplyMigrations = applyMigrations
	}
}

func WithPostgresOptions(f func(db *sql.DB)) option {
	return func(o *options) {
		o.PostgresOptions = f
	}
}

// WithMaxOpenConns caps the number of open connections to the database.
// Defaults to DefaultMaxOpenConns (20): database/sql's unlimited default lets
// many workers exhaust the server's connection limit. Set this to a value your
// PostgreSQL can serve, or 0 to restore unlimited opens.
func WithMaxOpenConns(n int) option {
	return func(o *options) {
		o.MaxOpenConns = &n
	}
}

// WithMaxIdleConns sets the number of idle connections kept in the pool.
// Defaults to DefaultMaxIdleConns (10): database/sql's default of 2 causes
// connection churn under steady load. Set 0 to disable connection reuse
// entirely (every query opens a fresh connection).
func WithMaxIdleConns(n int) option {
	return func(o *options) {
		o.MaxIdleConns = &n
	}
}

// WithConnMaxLifetime bounds how long a connection may be reused. A nonzero
// value lets connections recycle, which helps with proxies (e.g. PgBouncer) and
// server-side connection limits.
func WithConnMaxLifetime(d time.Duration) option {
	return func(o *options) {
		o.ConnMaxLifetime = &d
	}
}

// WithConnMaxIdleTime bounds how long an idle connection is kept before being
// closed. A shorter value shrinks the pool during quiet periods.
func WithConnMaxIdleTime(d time.Duration) option {
	return func(o *options) {
		o.ConnMaxIdleTime = &d
	}
}

// WithBackendOptions allows to pass generic backend options.
func WithBackendOptions(opts ...backend.BackendOption) option {
	return func(o *options) {
		for _, opt := range opts {
			opt(o.Options)
		}
	}
}

func (o *options) validate() error {
	if o.SSLMode != "" {
		if _, ok := validSSLModes[o.SSLMode]; !ok {
			return fmt.Errorf("invalid sslmode %q: must be one of disable, allow, prefer, require, verify-ca, verify-full", o.SSLMode)
		}
	}
	if err := o.validatePool(); err != nil {
		return err
	}
	return o.validateSchema()
}

// Connection pool bounds applied when the corresponding option is not set.
// They replace database/sql's defaults (unlimited open, 2 idle): unlimited
// open lets a burst of task completions and heartbeats exhaust Postgres'
// max_connections, and 2 idle connections force reconnect churn under load.
// WithMaxOpenConns(0) restores unlimited opens; WithMaxIdleConns(0) disables
// connection reuse entirely.
//
// Note when task notifications are enabled: the LISTEN loop holds one
// dedicated connection for the process lifetime, so effective query capacity
// is MaxOpenConns-1 — leave headroom (the default of 20 does).
const (
	DefaultMaxOpenConns = 20
	DefaultMaxIdleConns = 10
)

// applyPool applies connection-pool limits to db. Explicit options win;
// otherwise the Default* bounds above apply.
// configurePool applies pool limits and then the raw PostgresOptions hook. The
// hook runs last, so a caller that configures the pool there
// (db.SetMaxOpenConns etc.) is not overwritten by the defaults or typed options.
func (o *options) configurePool(db *sql.DB) {
	o.applyPool(db)

	if o.PostgresOptions != nil {
		o.PostgresOptions(db)
	}
}

func (o *options) applyPool(db *sql.DB) {
	if o.MaxOpenConns != nil {
		db.SetMaxOpenConns(*o.MaxOpenConns)
	} else {
		db.SetMaxOpenConns(DefaultMaxOpenConns)
	}
	if o.MaxIdleConns != nil {
		db.SetMaxIdleConns(*o.MaxIdleConns)
	} else {
		db.SetMaxIdleConns(DefaultMaxIdleConns)
	}
	if o.ConnMaxLifetime != nil {
		db.SetConnMaxLifetime(*o.ConnMaxLifetime)
	}
	if o.ConnMaxIdleTime != nil {
		db.SetConnMaxIdleTime(*o.ConnMaxIdleTime)
	}
}

func (o *options) validatePool() error {
	if o.MaxOpenConns != nil && *o.MaxOpenConns < 0 {
		return fmt.Errorf("invalid MaxOpenConns %d: must be >= 0", *o.MaxOpenConns)
	}
	if o.MaxIdleConns != nil && *o.MaxIdleConns < 0 {
		return fmt.Errorf("invalid MaxIdleConns %d: must be >= 0", *o.MaxIdleConns)
	}
	if o.ConnMaxLifetime != nil && *o.ConnMaxLifetime < 0 {
		return fmt.Errorf("invalid ConnMaxLifetime %s: must be >= 0", *o.ConnMaxLifetime)
	}
	if o.ConnMaxIdleTime != nil && *o.ConnMaxIdleTime < 0 {
		return fmt.Errorf("invalid ConnMaxIdleTime %s: must be >= 0", *o.ConnMaxIdleTime)
	}
	return nil
}

// sslMode returns the configured sslmode. When unset it is host-aware: "prefer"
// for loopback (try TLS, fall back to non-TLS, so a local server without TLS
// still connects) and "require" elsewhere, so remote connections are encrypted
// rather than silently downgraded. Pass WithSSLMode("disable") explicitly when
// the network path is already protected.
func (o *options) sslMode(host string) string {
	if o.SSLMode != "" {
		return o.SSLMode
	}

	if isLoopbackHost(host) {
		return "prefer"
	}

	return "require"
}

// isLoopbackHost reports whether host is the local machine. Loopback connections
// keep the libpq-compatible "prefer" default so a local Postgres without TLS is
// still usable; remote hosts default to "require".
func isLoopbackHost(host string) bool {
	switch host {
	case "localhost", "127.0.0.1", "::1", "[::1]":
		return true
	}

	// 127.0.0.0/8 is all loopback; accept the common textual forms.
	return strings.HasPrefix(host, "127.")
}

// validateSchema returns an error if the configured schema name is not a valid identifier.
func (o *options) validateSchema() error {
	if o.Schema == "" {
		return nil
	}
	if !validSchemaName.MatchString(o.Schema) {
		return fmt.Errorf("invalid schema name %q: must match %s", o.Schema, validSchemaName.String())
	}
	return nil
}
