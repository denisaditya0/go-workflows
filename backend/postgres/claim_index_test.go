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

// Test_PostgresBackend_ClaimIndexes verifies migration 000013 creates the indexes
// that back the batch claim queries and the stats aggregation. The trigram index is
// only asserted when pg_trgm is available, because the migration treats it as
// optional.
func Test_PostgresBackend_ClaimIndexes(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_claimidx_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	ctx := context.Background()

	want := map[string][]string{
		"idx_instances_claim":  {"queue", "id", "state = 0", "completed_at IS NULL"},
		"idx_activities_claim": {"queue", "id", "locked_until IS NULL"},
		"idx_activities_queue": {"queue"},
	}
	for name, fragments := range want {
		var indexdef string
		if err := b.db.QueryRowContext(ctx,
			`SELECT indexdef FROM pg_indexes
			 WHERE schemaname = 'public' AND indexname = $1`, name,
		).Scan(&indexdef); err != nil {
			t.Fatalf("expected index %q to exist: %v", name, err)
		}
		for _, fragment := range fragments {
			if !strings.Contains(indexdef, fragment) {
				t.Fatalf("index %q definition %q missing %q", name, indexdef, fragment)
			}
		}
	}

	var hasTrgm bool
	if err := b.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')`,
	).Scan(&hasTrgm); err != nil {
		t.Fatal(err)
	}

	var trgmExists bool
	if err := b.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_instances_workflow_name_trgm')`,
	).Scan(&trgmExists); err != nil {
		t.Fatal(err)
	}

	if hasTrgm && !trgmExists {
		t.Fatal("pg_trgm is installed but idx_instances_workflow_name_trgm was not created")
	}
	if !hasTrgm && trgmExists {
		t.Fatal("trigram index exists without the pg_trgm extension")
	}
}
