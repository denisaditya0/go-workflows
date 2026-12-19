package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/stretchr/testify/require"
	"uuid"
)

func createAgedInstance(t *testing.T, b *postgresBackend, createdAt time.Time) *diag.WorkflowInstanceRef {
	t.Helper()

	instance := core.NewWorkflowInstance("cursor-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(context.Background(), instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	_, err := b.db.ExecContext(context.Background(),
		`UPDATE instances SET created_at = $1 WHERE instance_id = $2 AND execution_id = $3`,
		createdAt, instance.InstanceID, instance.ExecutionID)
	require.NoError(t, err)

	return &diag.WorkflowInstanceRef{Instance: instance, CreatedAt: createdAt}
}

// Test_PostgresBackend_InstanceCursorSurvivesDeletedRow verifies the cursor form
// of the instance list does not depend on the cursor row still existing: the
// next page is returned after the cursor row has been deleted (retention or
// ContinueAsNew cleanup).
func Test_PostgresBackend_InstanceCursorSurvivesDeletedRow(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(0),
		backend.WithMaxPendingSignalBytes(0),
	)
	ctx := context.Background()

	now := time.Now().UTC().Truncate(time.Second)
	newest := createAgedInstance(t, b, now.Add(-1*time.Second))
	middle := createAgedInstance(t, b, now.Add(-2*time.Second))
	oldest := createAgedInstance(t, b, now.Add(-3*time.Second))
	_ = oldest

	first, err := b.GetWorkflowInstancesAfter(ctx, diag.InstanceFilter{}, nil, 2)
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.Equal(t, newest.Instance.InstanceID, first[0].Instance.InstanceID)
	require.Equal(t, middle.Instance.InstanceID, first[1].Instance.InstanceID)

	cursor := &diag.InstanceCursor{
		CreatedAt:   first[1].CreatedAt,
		InstanceID:  first[1].Instance.InstanceID,
		ExecutionID: first[1].Instance.ExecutionID,
	}

	// The middle row disappears between pages.
	_, err = b.db.ExecContext(ctx, `DELETE FROM instances WHERE instance_id = $1 AND execution_id = $2`,
		middle.Instance.InstanceID, middle.Instance.ExecutionID)
	require.NoError(t, err)

	next, err := b.GetWorkflowInstancesAfter(ctx, diag.InstanceFilter{}, cursor, 2)
	require.NoError(t, err)
	require.Len(t, next, 1, "paging must continue after a deleted cursor row")
	require.Equal(t, oldest.Instance.InstanceID, next[0].Instance.InstanceID)
}
