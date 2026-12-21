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

func newTestStartEvent(t *testing.T, name string) *history.Event {
	t.Helper()

	return history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault, Name: name})
}

func Test_PostgresBackend_SignalWithStart_StartsAndSignalsAtomically(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("sws-"+uuid.New().String(), uuid.New().String())
	start := newTestStartEvent(t, "SignalWithStartWorkflow")
	signal := newTestSignalEvent(t, "go", "value")

	target, created, err := b.SignalWithStart(ctx, instance, start, signal)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, instance.InstanceID, target.InstanceID)
	require.Equal(t, instance.ExecutionID, target.ExecutionID)

	state, err := b.GetWorkflowInstanceState(ctx, instance)
	require.NoError(t, err)
	require.Equal(t, core.WorkflowInstanceStateActive, state)

	// Both events are pending, start first, so the first task sees the execution
	// start before the signal.
	rows, err := b.db.QueryContext(ctx,
		`SELECT event_type FROM pending_events WHERE instance_id = $1 AND execution_id = $2 ORDER BY id`,
		instance.InstanceID, instance.ExecutionID)
	require.NoError(t, err)
	defer rows.Close()

	var types []history.EventType
	for rows.Next() {
		var et history.EventType
		require.NoError(t, rows.Scan(&et))
		types = append(types, et)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []history.EventType{history.EventType_WorkflowExecutionStarted, history.EventType_SignalReceived}, types)

	// A second call with a fresh execution ID must signal the active execution
	// instead of creating another one.
	other := core.NewWorkflowInstance(instance.InstanceID, uuid.New().String())
	target, created, err = b.SignalWithStart(ctx, other, newTestStartEvent(t, "SignalWithStartWorkflow"), newTestSignalEvent(t, "go", "second"))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, instance.ExecutionID, target.ExecutionID)

	var active int
	require.NoError(t, b.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM instances WHERE instance_id = $1 AND state = $2`,
		instance.InstanceID, core.WorkflowInstanceStateActive).Scan(&active))
	require.Equal(t, 1, active)
}

func Test_PostgresBackend_SignalWithStart_PendingSignalCap(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t, engine.WithMaxPendingSignalsPerInstance(1))
	ctx := context.Background()

	instance := core.NewWorkflowInstance("sws-"+uuid.New().String(), uuid.New().String())
	_, created, err := b.SignalWithStart(ctx, instance, newTestStartEvent(t, "SignalWithStartWorkflow"), newTestSignalEvent(t, "go", "first"))
	require.NoError(t, err)
	require.True(t, created)

	other := core.NewWorkflowInstance(instance.InstanceID, uuid.New().String())
	_, _, err = b.SignalWithStart(ctx, other, newTestStartEvent(t, "SignalWithStartWorkflow"), newTestSignalEvent(t, "go", "second"))
	require.ErrorIs(t, err, engine.ErrTooManyPendingSignals)
}
