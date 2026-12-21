package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/stretchr/testify/require"
	"uuid"
)

// Test_PostgresBackend_NextWorkflowTaskDueForInstance verifies the per-instance
// due hint: at rest it is zero (the visible start event is claimable now), and a
// future pending event (timer/retry) is reported as the next due time.
func Test_PostgresBackend_NextWorkflowTaskDueForInstance(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(0),
		backend.WithMaxPendingSignalBytes(0),
	)
	ctx := context.Background()
	instance := createTestInstance(t, b)

	due, err := b.NextWorkflowTaskDueForInstance(ctx, instance)
	require.NoError(t, err)
	require.True(t, due.IsZero(), "the visible start event is claimable now")

	// Simulate the start event having been consumed: only future work remains.
	_, err = b.db.ExecContext(ctx,
		`DELETE FROM pending_events WHERE instance_id = $1 AND execution_id = $2`,
		instance.InstanceID, instance.ExecutionID)
	require.NoError(t, err)

	future := time.Now().Add(30 * time.Minute).Truncate(time.Second)
	_, err = b.db.ExecContext(ctx, `
		INSERT INTO pending_events
			(event_id, sequence_id, instance_id, execution_id, event_type, timestamp, schedule_event_id, visible_at)
		VALUES ($1, $2, $3, $4, $5, now(), $6, $7)`,
		uuid.New().String(), 99, instance.InstanceID, instance.ExecutionID,
		int(history.EventType_TimerFired), 99, future,
	)
	require.NoError(t, err)

	due, err = b.NextWorkflowTaskDueForInstance(ctx, instance)
	require.NoError(t, err)
	require.WithinDuration(t, future, due, time.Second)
}
