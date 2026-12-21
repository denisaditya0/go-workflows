package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"uuid"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// Test_PostgresBackend_InstanceListIndex verifies migrations 000007/000019 create
// the (created_at DESC, instance_id DESC, execution_id DESC) index that backs the
// keyset-paginated list query, so the list does not sort on every page and ties
// are ordered deterministically.
func Test_PostgresBackend_InstanceListIndex(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_listidx_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	// NewPostgresBackend applies migrations by default.
	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	var indexdef string
	if err := b.db.QueryRowContext(context.Background(),
		`SELECT indexdef FROM pg_indexes
		 WHERE schemaname = 'public' AND tablename = 'instances' AND indexname = $1`,
		"idx_instances_created_at_instance_id_execution_id",
	).Scan(&indexdef); err != nil {
		t.Fatalf("expected instance list index to exist: %v", err)
	}

	// The index must order by all columns in the query's ORDER BY order,
	// otherwise the keyset list still sorts or paginates ambiguously.
	for _, want := range []string{"created_at DESC", "instance_id DESC", "execution_id DESC"} {
		if !strings.Contains(indexdef, want) {
			t.Fatalf("index definition %q missing %q", indexdef, want)
		}
	}
}

// Test_PostgresBackend_RetentionIndex verifies migration 000018 creates the
// partial (completed_at, id) index that the retention sweep scans and orders by.
func Test_PostgresBackend_RetentionIndex(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_retidx_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	var indexdef string
	if err := b.db.QueryRowContext(context.Background(),
		`SELECT indexdef FROM pg_indexes
		 WHERE schemaname = 'public' AND tablename = 'instances' AND indexname = $1`,
		"idx_instances_completed_at_id",
	).Scan(&indexdef); err != nil {
		t.Fatalf("expected retention index to exist: %v", err)
	}

	for _, want := range []string{"completed_at", "id"} {
		if !strings.Contains(indexdef, want) {
			t.Fatalf("index definition %q missing %q", indexdef, want)
		}
	}
	if !strings.Contains(indexdef, "WHERE (completed_at IS NOT NULL)") {
		t.Fatalf("retention index must be partial on completed rows: %q", indexdef)
	}
}
