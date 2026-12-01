package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Test_PostgresBackend_InstanceListIndex verifies migration 000007 creates the
// (created_at DESC, instance_id DESC) index that backs the keyset-paginated
// GetWorkflowInstancesFiltered query, so the list does not sort on every page.
func Test_PostgresBackend_InstanceListIndex(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_listidx_" + strings.ReplaceAll(uuid.NewString(), "-", "")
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
		"idx_instances_created_at_instance_id",
	).Scan(&indexdef); err != nil {
		t.Fatalf("expected instance list index to exist: %v", err)
	}

	// The index must order by both columns in the query's ORDER BY order, otherwise
	// the keyset list still sorts.
	for _, want := range []string{"created_at DESC", "instance_id DESC"} {
		if !strings.Contains(indexdef, want) {
			t.Fatalf("index definition %q missing %q", indexdef, want)
		}
	}
}
