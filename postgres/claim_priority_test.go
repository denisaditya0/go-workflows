package postgres

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

func createQueuedInstance(t *testing.T, b *postgresBackend, queue workflow.Queue) string {
	t.Helper()

	instanceID := "priority-" + uuid.New().String()
	instance := core.NewWorkflowInstance(instanceID, uuid.New().String())

	require.NoError(t, b.CreateWorkflowInstance(context.Background(), instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: queue},
	)))

	return instanceID
}

// Test_PostgresBackend_ClaimPrioritizesSystemQueue verifies a `_system_` task is
// claimed before older work on a user queue, so internal workflows cannot be
// starved by a backlog.
func Test_PostgresBackend_ClaimPrioritizesSystemQueue(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		engine.WithMaxPendingSignalsPerInstance(0),
		engine.WithMaxPendingSignalBytes(0),
	)
	ctx := context.Background()
	queues := []workflow.Queue{workflow.QueueDefault, core.QueueSystem}

	// The user-queue instance is older (lower id); the system one is newest.
	createQueuedInstance(t, b, workflow.QueueDefault)
	systemInstance := createQueuedInstance(t, b, core.QueueSystem)

	single, err := b.GetWorkflowTask(ctx, queues)
	require.NoError(t, err)
	require.NotNil(t, single)
	require.Equal(t, systemInstance, single.WorkflowInstance.InstanceID,
		"a single claim must prefer the system queue")

	// The system task is now locked, so a batch claim returns the remaining one.
	batch, err := b.GetWorkflowTasks(ctx, queues, 2)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, workflow.QueueDefault, batch[0].Queue)
}
