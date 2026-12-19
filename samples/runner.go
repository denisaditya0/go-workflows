package samples

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/http"
	"regexp"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/postgres"
	"github.com/denisaditya0/go-workflows/diag"
	diagtempl "github.com/denisaditya0/go-workflows/diag/templ"
	"github.com/denisaditya0/go-workflows/internal/pgenv"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// validDatabaseName matches plain Postgres identifiers (letters, digits,
// underscores, hyphens — sample names like "continue-as-new" use hyphens).
// Database names cannot be passed as bind parameters, so name is validated
// here and then double-quoted in the DDL below; the check guarantees it
// contains no quotes or other metacharacters, so it must never be
// caller-controlled without this validation.
var validDatabaseName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)

// GetBackend returns a Postgres-backed backend for the samples.
//
// Connection settings come from POSTGRES_* environment variables or the
// repository .env file (see .env.example); POSTGRES_PASSWORD is required.
//
// A dedicated database named after the sample is created (dropped and recreated
// when recreate is true) so each sample runs in isolation. A diagnostics UI is
// served at http://localhost:3000/diag.
func GetBackend(name string, recreate bool, opt ...backend.BackendOption) backend.Backend {
	b := NewBackend(name, recreate, opt...)

	db, ok := b.(diag.Backend)
	if !ok {
		panic("samples: backend does not implement diag.Backend")
	}

	// Start diagnostic server under /diag. Bound to loopback: the UI exposes
	// workflow payloads and cancel/terminate/remove actions and is
	// unauthenticated by default (see diag/templ.Options.Auth).
	m := http.NewServeMux()
	m.Handle("/diag/", http.StripPrefix("/diag", diagtempl.NewServeMux(db)))
	Serve("127.0.0.1:3000", m)

	log.Println("Debug UI available at http://localhost:3000/diag")

	return b
}

// NewBackend returns a Postgres-backed backend for the samples without starting
// the diagnostics HTTP server. Use it when a sample serves its own UI (for
// example, mounting diag/templ and the dashboard JSON API on a single port).
func NewBackend(name string, recreate bool, opt ...backend.BackendOption) backend.Backend {
	flag.Parse()

	if !validDatabaseName.MatchString(name) {
		panic(fmt.Errorf("invalid database name %q: must match %s", name, validDatabaseName))
	}

	cfg := pgenv.MustLoad()

	db, err := sql.Open("pgx", cfg.DSN("postgres"))
	if err != nil {
		panic(err)
	}
	defer db.Close()

	// The name is double-quoted so hyphenated identifiers work; the validation
	// above guarantees it cannot escape the quotes.
	if recreate {
		if _, err := db.Exec(`DROP DATABASE IF EXISTS "` + name + `" WITH (FORCE)`); err != nil {
			panic(fmt.Errorf("dropping database: %w", err))
		}
	}

	// CREATE DATABASE fails if it already exists; ignore that error so repeated
	// runs without recreate still work.
	if _, err := db.Exec(`CREATE DATABASE "` + name + `"`); err != nil {
		log.Printf("note: could not create database %q (it may already exist): %v", name, err)
	}

	return postgres.NewPostgresBackend(cfg.Host, cfg.Port, cfg.User, cfg.Password, name, postgres.WithBackendOptions(opt...))
}
