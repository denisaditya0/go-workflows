package postgres

import (
	"database/sql"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestOptions_ApplyPool(t *testing.T) {
	// sql.Open is lazy, so no server is needed to exercise pool configuration.
	db, err := sql.Open("pgx", "postgres://u:p@localhost:5432/db?sslmode=disable")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	maxOpen := 12
	maxIdle := 6
	lifetime := 30 * time.Minute
	idleTime := 5 * time.Minute
	o := &options{
		MaxOpenConns:    &maxOpen,
		MaxIdleConns:    &maxIdle,
		ConnMaxLifetime: &lifetime,
		ConnMaxIdleTime: &idleTime,
	}
	if err := o.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	o.applyPool(db)

	if got := db.Stats().MaxOpenConnections; got != maxOpen {
		t.Errorf("MaxOpenConnections = %d, want %d", got, maxOpen)
	}
}

func TestOptions_ApplyPoolDefaults(t *testing.T) {
	// sql.Open is lazy, so no server is needed to exercise pool configuration.
	db, err := sql.Open("pgx", "postgres://u:p@localhost:5432/db?sslmode=disable")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// No options set: the Default* bounds must apply instead of database/sql's
	// unlimited-open default, so a burst of task completions cannot exhaust
	// Postgres' max_connections.
	o := &options{}
	o.applyPool(db)

	if got := db.Stats().MaxOpenConnections; got != DefaultMaxOpenConns {
		t.Errorf("default MaxOpenConnections = %d, want %d", got, DefaultMaxOpenConns)
	}

	// An explicit option still wins over the default.
	explicit := 3
	o2 := &options{MaxOpenConns: &explicit}
	o2.applyPool(db)
	if got := db.Stats().MaxOpenConnections; got != explicit {
		t.Errorf("explicit MaxOpenConnections = %d, want %d", got, explicit)
	}
}

func TestOptions_ConfigurePoolHookWins(t *testing.T) {
	// sql.Open is lazy, so no server is needed to exercise pool configuration.
	db, err := sql.Open("pgx", "postgres://u:p@localhost:5432/db?sslmode=disable")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// PostgresOptions is the raw escape hatch and runs after the defaults/typed
	// options, so a hook that sets the pool itself is not overwritten.
	o := &options{
		PostgresOptions: func(db *sql.DB) {
			db.SetMaxOpenConns(7)
			db.SetMaxIdleConns(3)
		},
	}
	o.configurePool(db)

	if got := db.Stats().MaxOpenConnections; got != 7 {
		t.Errorf("MaxOpenConnections = %d, want 7 from the PostgresOptions hook", got)
	}

	// Without a hook, the default still applies.
	o2 := &options{}
	o2.configurePool(db)
	if got := db.Stats().MaxOpenConnections; got != DefaultMaxOpenConns {
		t.Errorf("default MaxOpenConnections = %d, want %d", got, DefaultMaxOpenConns)
	}
}

func TestOptions_ValidatePool(t *testing.T) {
	neg := -1
	dur := -time.Second
	cases := map[string]*options{
		"max open":  {MaxOpenConns: &neg},
		"max idle":  {MaxIdleConns: &neg},
		"lifetime":  {ConnMaxLifetime: &dur},
		"idle time": {ConnMaxIdleTime: &dur},
	}
	for name, o := range cases {
		if err := o.validate(); err == nil {
			t.Errorf("%s: expected negative value to be rejected", name)
		}
	}

	zero := 0
	zeroDur := time.Duration(0)
	ok := &options{MaxOpenConns: &zero, MaxIdleConns: &zero, ConnMaxLifetime: &zeroDur, ConnMaxIdleTime: &zeroDur}
	if err := ok.validate(); err != nil {
		t.Errorf("zero values should be valid, got %v", err)
	}
}

func TestOptions_SSLMode(t *testing.T) {
	valid := []string{"", "disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
	for _, mode := range valid {
		o := &options{SSLMode: mode}
		if err := o.validate(); err != nil {
			t.Errorf("expected sslmode %q to be valid, got %v", mode, err)
		}
	}

	o := &options{}
	if got := o.sslMode("localhost"); got != "prefer" {
		t.Errorf("loopback sslmode = %q, want prefer", got)
	}

	o = &options{}
	if got := o.sslMode("db.internal"); got != "require" {
		t.Errorf("remote sslmode = %q, want require", got)
	}

	o = &options{SSLMode: "disable"}
	if got := o.sslMode("db.internal"); got != "disable" {
		t.Errorf("configured sslmode = %q, want disable", got)
	}

	for _, mode := range []string{"furious", "require-full", "true"} {
		o := &options{SSLMode: mode}
		if err := o.validate(); err == nil {
			t.Errorf("expected sslmode %q to be rejected", mode)
		}
	}
}
