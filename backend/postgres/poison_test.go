package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Test_PostgresBackend_RecordWorkflowTaskFailure verifies migration 000008's counter
// and the quarantine threshold used to stop retrying a poisoned workflow.
func Test_PostgresBackend_RecordWorkflowTaskFailure(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_poison_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName,
		WithBackendOptions(backend.WithMaxWorkflowTaskAttempts(3)))
	defer b.db.Close()

	ctx := context.Background()

	instance := core.NewWorkflowInstance("poison-"+uuid.NewString(), uuid.NewString())
	if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	task := &backend.WorkflowTask{WorkflowInstance: instance}

	// Two failures stay below the threshold, the third quarantines.
	for i := 1; i <= 3; i++ {
		quarantined, err := b.RecordWorkflowTaskFailure(ctx, task)
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		if wantQuarantine := i >= 3; quarantined != wantQuarantine {
			t.Fatalf("failure %d: quarantined=%v, want %v", i, quarantined, wantQuarantine)
		}
	}

	var count int
	if err := b.db.QueryRowContext(ctx,
		"SELECT task_failure_count FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("task_failure_count = %d, want 3", count)
	}
}
