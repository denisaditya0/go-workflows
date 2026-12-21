package postgres

import (
	"context"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

// Test_PostgresBackend_GetStatsCountsInstancesNotEvents verifies a burst of
// pending events on one instance is still a single claimable workflow task.
func Test_PostgresBackend_GetStatsCountsInstancesNotEvents(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(0),
		backend.WithMaxPendingSignalBytes(0),
	)
	ctx := context.Background()
	instance := createTestInstance(t, b)

	for i := 0; i < 3; i++ {
		require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "burst", nil)))
	}

	stats, err := b.GetStats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.ActiveWorkflowInstances)
	require.Equal(t, int64(1), stats.PendingWorkflowTasks[workflow.QueueDefault],
		"four pending events are one claimable task, not four")
}
