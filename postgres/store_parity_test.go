package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

// claimShape is the part of a claimed task that a caller relies on. Comparing it
// between entry points pins row selection and event loading to the same rules.
type claimShape struct {
	InstanceID   string
	ExecutionID  string
	Queue        core.Queue
	LastSequence int64
	Events       []string
}

func shapeOf(task *engine.WorkflowTask) claimShape {
	events := make([]string, len(task.NewEvents))
	for i, e := range task.NewEvents {
		events[i] = e.Type.String()
	}

	return claimShape{
		InstanceID:   task.WorkflowInstance.InstanceID,
		ExecutionID:  task.WorkflowInstance.ExecutionID,
		Queue:        task.Queue,
		LastSequence: task.LastSequenceID,
		Events:       events,
	}
}

func createParityInstance(t *testing.T, b *postgresBackend, id string) *core.WorkflowInstance {
	t.Helper()

	return createParityInstanceOn(t, b, id, core.QueueDefault)
}

func createParityInstanceOn(t *testing.T, b *postgresBackend, id string, queue core.Queue) *core.WorkflowInstance {
	t.Helper()
	ctx := context.Background()

	wfi := core.NewWorkflowInstance(id, "exec-"+id)
	started := history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: queue, Name: "parity"})
	require.NoError(t, b.CreateWorkflowInstance(ctx, wfi, started))

	return wfi
}

func signalParityInstance(t *testing.T, b *postgresBackend, id, name string) {
	t.Helper()

	event := history.NewPendingEvent(time.Now(), history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{Name: name})
	require.NoError(t, b.SignalWorkflow(context.Background(), id, event))
}

func releaseWorkflowLease(t *testing.T, b *postgresBackend, instance *core.WorkflowInstance) {
	t.Helper()

	_, err := b.db.ExecContext(context.Background(),
		`UPDATE instances SET locked_until = NULL, worker = NULL WHERE instance_id = $1 AND execution_id = $2`,
		instance.InstanceID, instance.ExecutionID)
	require.NoError(t, err)
}

// Test_PostgresBackend_ActivityClaimParity is the activity counterpart: both
// entry points return the oldest claimable activity with its attributes decoded.
func Test_PostgresBackend_ActivityClaimParity(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 10)
	ctx := context.Background()
	queues := []workflow.Queue{workflow.QueueDefault, core.QueueSystem}

	insertActivity := func(id string, scheduleEventID int64) {
		t.Helper()

		attributes := &history.ActivityScheduledAttributes{Name: "act-" + id, Queue: core.QueueDefault}
		data, err := history.SerializeAttributes(attributes)
		require.NoError(t, err)

		instanceID, executionID := "i-"+id, "e-"+id
		_, err = b.db.ExecContext(ctx,
			`INSERT INTO activities (activity_id, instance_id, execution_id, event_type, queue, timestamp, schedule_event_id)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			"ev-"+id, instanceID, executionID, int(history.EventType_ActivityScheduled),
			string(workflow.QueueDefault), time.Now(), scheduleEventID)
		require.NoError(t, err)

		_, err = b.db.ExecContext(ctx,
			`INSERT INTO attributes (event_id, instance_id, execution_id, data) VALUES ($1, $2, $3, $4)`,
			"ev-"+id, instanceID, executionID, data)
		require.NoError(t, err)
	}

	insertActivity("a1", 1)
	insertActivity("a2", 2)

	single, err := b.GetActivityTask(ctx, queues)
	require.NoError(t, err)
	require.NotNil(t, single)
	require.Equal(t, "ev-a1", single.ActivityID, "single claim must take the oldest activity")

	if _, err := b.db.ExecContext(ctx,
		`UPDATE activities SET locked_until = NULL, worker = NULL WHERE activity_id = $1`, single.ActivityID); err != nil {
		t.Fatalf("releasing activity lease: %v", err)
	}

	batch, err := b.GetActivityTasks(ctx, queues, 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)

	require.Equal(t, single.ActivityID, batch[0].ActivityID)
	require.Equal(t, single.Queue, batch[0].Queue)
	require.Equal(t, single.Event.Type, batch[0].Event.Type)
	require.Equal(t, single.Event.Attributes, batch[0].Event.Attributes)
}

// select the same task with the same events and ordering. The worker uses one or
// the other depending on BatchSize, so a drift here changes scheduling silently.
func Test_PostgresBackend_ClaimParity(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 10)
	ctx := context.Background()
	queues := []workflow.Queue{workflow.QueueDefault, core.QueueSystem}

	createParityInstance(t, b, "a")
	createParityInstance(t, b, "b")
	// Pending signals must be loaded in the same order/count by both paths.
	signalParityInstance(t, b, "a", "first")
	signalParityInstance(t, b, "a", "second")

	single, err := b.GetWorkflowTask(ctx, queues)
	require.NoError(t, err)
	require.NotNil(t, single)
	require.Equal(t, "a", single.WorkflowInstance.InstanceID, "single claim must take the oldest non-system task")
	require.Len(t, single.NewEvents, 3, "start plus two pending signals")

	// Put the row back in the queue so the batch path sees the same state.
	releaseWorkflowLease(t, b, single.WorkflowInstance)

	batch, err := b.GetWorkflowTasks(ctx, queues, 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)

	require.Equal(t, shapeOf(single), shapeOf(batch[0]),
		"single and batch claims must select the same task and events")

	// _system_ work jumps the queue regardless of age: create it after "b" and
	// require both paths to prefer it.
	releaseWorkflowLease(t, b, batch[0].WorkflowInstance)
	createParityInstanceOn(t, b, "system", core.QueueSystem)

	systemSingle, err := b.GetWorkflowTask(ctx, queues)
	require.NoError(t, err)
	require.NotNil(t, systemSingle)
	require.Equal(t, "system", systemSingle.WorkflowInstance.InstanceID)

	releaseWorkflowLease(t, b, systemSingle.WorkflowInstance)

	systemBatch, err := b.GetWorkflowTasks(ctx, queues, 1)
	require.NoError(t, err)
	require.Len(t, systemBatch, 1)
	require.Equal(t, "system", systemBatch[0].WorkflowInstance.InstanceID)
	require.Equal(t, shapeOf(systemSingle), shapeOf(systemBatch[0]))
}
