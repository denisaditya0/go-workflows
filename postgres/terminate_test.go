package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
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

	instance := core.NewWorkflowInstance("term-"+uuid.New().String(), uuid.New().String())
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
	missing := core.NewWorkflowInstance("missing-"+uuid.New().String(), uuid.New().String())
	if err := b.TerminateWorkflowInstance(ctx, missing, event); !errors.Is(err, engine.ErrInstanceNotFound) {
		t.Fatalf("expected ErrInstanceNotFound, got %v", err)
	}
}

// Test_PostgresBackend_TerminateSubWorkflowUnblocksParent verifies terminating a
// sub-workflow delivers a SubWorkflowFailed event to its parent so the parent's
// awaited future does not hang forever.
func Test_PostgresBackend_TerminateSubWorkflowUnblocksParent(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	parent := core.NewWorkflowInstance("parent-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(ctx, parent, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	const parentEventID = 42
	child := core.NewSubWorkflowInstance("child-"+uuid.New().String(), uuid.New().String(), parent, parentEventID)
	require.NoError(t, b.CreateWorkflowInstance(ctx, child, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	termEvent := history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionTerminated,
		&history.WorkflowExecutionTerminatedAttributes{Reason: "stop child"})
	require.NoError(t, b.TerminateWorkflowInstance(ctx, child, termEvent))

	var (
		eventType       int
		scheduleEventID int64
	)
	require.NoError(t, b.db.QueryRowContext(ctx,
		`SELECT event_type, schedule_event_id FROM pending_events
		 WHERE instance_id = $1 AND execution_id = $2 AND event_type = $3`,
		parent.InstanceID, parent.ExecutionID, int(history.EventType_SubWorkflowFailed),
	).Scan(&eventType, &scheduleEventID))
	require.Equal(t, int(history.EventType_SubWorkflowFailed), eventType)
	require.Equal(t, int64(parentEventID), scheduleEventID)
}
