package postgres

import (
	"context"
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

func countInstanceRows(t *testing.T, b *postgresBackend, table, instanceID, executionID string) int {
	t.Helper()

	var n int
	// table is a fixed identifier from the test, not user input.
	query := "SELECT COUNT(*) FROM " + table + " WHERE instance_id = $1 AND execution_id = $2"
	if err := b.db.QueryRowContext(context.Background(), query, instanceID, executionID).Scan(&n); err != nil {
		t.Fatalf("counting %s: %v", table, err)
	}
	return n
}

// Test_PostgresBackend_RemoveDeletesAllInstanceRows verifies removal (and bulk retention
// removal) deletes every table keyed on the execution, including queued pending events
// and activities, so no orphaned rows accumulate.
func Test_PostgresBackend_RemoveDeletesAllInstanceRows(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	createFinished := func() *core.WorkflowInstance {
		t.Helper()

		instance := core.NewWorkflowInstance("rm-"+uuid.New().String(), uuid.New().String())
		if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
		)); err != nil {
			t.Fatalf("creating instance: %v", err)
		}

		// Removal requires a terminal instance; the queued start event is intentionally
		// left in pending_events so the cleanup is exercised.
		if _, err := b.db.ExecContext(ctx,
			"UPDATE instances SET state = $1, completed_at = now() WHERE instance_id = $2 AND execution_id = $3",
			int(core.WorkflowInstanceStateFinished), instance.InstanceID, instance.ExecutionID,
		); err != nil {
			t.Fatalf("marking finished: %v", err)
		}

		return instance
	}

	single := createFinished()
	require.Equal(t, 1, countInstanceRows(t, b, "pending_events", single.InstanceID, single.ExecutionID))

	require.NoError(t, b.RemoveWorkflowInstance(ctx, single))
	for _, table := range []string{"instances", "history", "attributes", "pending_events", "activities"} {
		require.Zero(t, countInstanceRows(t, b, table, single.InstanceID, single.ExecutionID), table)
	}

	bulk := createFinished()
	require.Equal(t, 1, countInstanceRows(t, b, "pending_events", bulk.InstanceID, bulk.ExecutionID))

	// An active instance is not finished and must survive a retention sweep.
	active := core.NewWorkflowInstance("rm-active-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, active, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating active instance: %v", err)
	}
	activeRows := countInstanceRows(t, b, "instances", active.InstanceID, active.ExecutionID)

	require.NoError(t, b.RemoveWorkflowInstances(ctx, engine.RemoveFinishedBefore(time.Now().Add(time.Hour))))
	require.Zero(t, countInstanceRows(t, b, "pending_events", bulk.InstanceID, bulk.ExecutionID))
	require.Zero(t, countInstanceRows(t, b, "instances", bulk.InstanceID, bulk.ExecutionID))
	require.Equal(t, activeRows, countInstanceRows(t, b, "instances", active.InstanceID, active.ExecutionID),
		"bulk removal must not touch active instances")

	// The single path refuses the same instance instead of deleting it.
	if err := b.RemoveWorkflowInstance(ctx, active); !errors.Is(err, engine.ErrInstanceNotFinished) {
		t.Fatalf("removing active instance error = %v, want ErrInstanceNotFinished", err)
	}
	require.Equal(t, activeRows, countInstanceRows(t, b, "instances", active.InstanceID, active.ExecutionID))
}
