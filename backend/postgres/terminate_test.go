package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/google/uuid"
)

// Test_PostgresBackend_TerminateWorkflowInstance verifies a forced terminate marks
// the instance finished, records a WorkflowExecutionTerminated history event, clears
// queued work, and is idempotent.
func Test_PostgresBackend_TerminateWorkflowInstance(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("term-"+uuid.NewString(), uuid.NewString())
	if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	event := history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionTerminated,
		&history.WorkflowExecutionTerminatedAttributes{Reason: "test"})

	if err := b.TerminateWorkflowInstance(ctx, instance, event); err != nil {
		t.Fatalf("terminate: %v", err)
	}

	var (
		state       int
		completedAt sql.NullTime
		errCol      []byte
	)
	if err := b.db.QueryRowContext(ctx,
		"SELECT state, completed_at, error FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&state, &completedAt, &errCol); err != nil {
		t.Fatal(err)
	}
	if core.WorkflowInstanceState(state) != core.WorkflowInstanceStateFinished {
		t.Fatalf("state = %d, want Finished", state)
	}
	if !completedAt.Valid {
		t.Fatal("expected completed_at to be set")
	}
	if len(errCol) == 0 {
		t.Fatal("expected error column to be set")
	}

	var pending int
	if err := b.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM pending_events WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending events = %d, want 0", pending)
	}

	var terminated int
	if err := b.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM history WHERE instance_id = $1 AND execution_id = $2 AND event_type = $3",
		instance.InstanceID, instance.ExecutionID, int(history.EventType_WorkflowExecutionTerminated),
	).Scan(&terminated); err != nil {
		t.Fatal(err)
	}
	if terminated != 1 {
		t.Fatalf("terminated history events = %d, want 1", terminated)
	}

	// Terminate is idempotent.
	if err := b.TerminateWorkflowInstance(ctx, instance, event); err != nil {
		t.Fatalf("second terminate: %v", err)
	}

	// Unknown instance.
	missing := core.NewWorkflowInstance("missing-"+uuid.NewString(), uuid.NewString())
	if err := b.TerminateWorkflowInstance(ctx, missing, event); !errors.Is(err, backend.ErrInstanceNotFound) {
		t.Fatalf("expected ErrInstanceNotFound, got %v", err)
	}
}
