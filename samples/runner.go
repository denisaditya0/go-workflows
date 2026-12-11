package samples

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"net/http"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/postgres"
	diagtempl "github.com/denisaditya0/go-workflows/diag/templ"
	"github.com/denisaditya0/go-workflows/internal/pgenv"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// GetBackend returns a Postgres-backed backend for the samples.
//
// Connection settings come from POSTGRES_* environment variables or the
// repository .env file (see .env.example); POSTGRES_PASSWORD is required.
//
// A dedicated database named after the sample is created (dropped and recreated
// when recreate is true) so each sample runs in isolation. A diagnostics UI is
// served at http://localhost:3000/diag.
func GetBackend(name string, recreate bool, opt ...backend.BackendOption) backend.Backend {
	flag.Parse()

	cfg := pgenv.MustLoad()

	db, err := sql.Open("pgx", cfg.DSN("postgres"))
	if err != nil {
		panic(err)
	}
	defer db.Close()

	if recreate {
		if _, err := db.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"); err != nil {
			panic(fmt.Errorf("dropping database: %w", err))
		}
	}

	// CREATE DATABASE fails if it already exists; ignore that error so repeated
	// runs without recreate still work.
	if _, err := db.Exec("CREATE DATABASE " + name); err != nil {
		log.Printf("note: could not create database %q (it may already exist): %v", name, err)
	}

	b := postgres.NewPostgresBackend(cfg.Host, cfg.Port, cfg.User, cfg.Password, name, postgres.WithBackendOptions(opt...))

	// Start diagnostic server under /diag. Bound to loopback: the UI exposes
	// workflow payloads and cancel/terminate/remove actions and is
	// unauthenticated by default (see diag/templ.Options.Auth).
	m := http.NewServeMux()
	m.Handle("/diag/", http.StripPrefix("/diag", diagtempl.NewServeMux(b)))
	Serve("127.0.0.1:3000", m)

	log.Println("Debug UI available at http://localhost:3000/diag")

	return b
}
