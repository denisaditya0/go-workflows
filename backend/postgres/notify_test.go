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

// Test_PostgresBackend_TaskReadyNotifies verifies the opt-in LISTEN/NOTIFY wakeup:
// inserting work fires the trigger and the backend's TaskReady channel receives.
func Test_PostgresBackend_TaskReadyNotifies(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()

	dbName := "test_notify_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName,
		WithBackendOptions(backend.WithTaskNotifications()))
	defer b.Close()

	notifier, ok := any(b).(backend.TaskNotifier)
	if !ok {
		t.Fatal("postgres backend does not implement backend.TaskNotifier")
	}

	ctx := context.Background()

	// The listener may not have connected yet when the first insert happens, so
	// retry with fresh work until a notification is observed.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		instance := core.NewWorkflowInstance("notify-"+uuid.NewString(), uuid.NewString())
		if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
		)); err != nil {
			t.Fatalf("creating instance: %v", err)
		}

		select {
		case <-notifier.TaskReady():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}

	t.Fatal("no task-ready notification received")
}
