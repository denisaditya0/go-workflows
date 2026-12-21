package postgres

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

// Test_PostgresBackend_ExtendWorkflowTaskAfterCompleteFails reproduces a live bug:
// ExtendWorkflowTask updates by worker name only (no locked_until IS NOT NULL or
// state = Active guard), so a heartbeat racing with completion can re-lock a
// completed task and block its next task for up to WorkflowLockTimeout.
func Test_PostgresBackend_ExtendWorkflowTaskAfterCompleteFails(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("lease-complete-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
	require.NoError(t, err)
	require.NotNil(t, task)

	finished := history.NewHistoryEvent(task.LastSequenceID+1, time.Now(),
		history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{})
	require.NoError(t, b.CompleteWorkflowTask(ctx, task, core.WorkflowInstanceStateFinished,
		[]*history.Event{finished}, nil, nil, nil))

	// A heartbeat racing after completion must not re-lock the completed task.
	err = b.ExtendWorkflowTask(ctx, task)
	require.Error(t, err, "ExtendWorkflowTask must fail for a task that was already completed")

	var lockedUntil sql.NullTime
	require.NoError(t, b.db.QueryRowContext(ctx,
		"SELECT locked_until FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&lockedUntil))
	require.False(t, lockedUntil.Valid, "completed workflow's locked_until must remain NULL")
}

// Test_PostgresBackend_ExtendActivityTaskLostLeaseReturnsError reproduces a live bug:
// ExtendActivityTask ignores RowsAffected and returns nil when the update matched no
// row, so a worker whose lease was stolen believes it still owns the activity.
func Test_PostgresBackend_ExtendActivityTaskLostLeaseReturnsError(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()
	activityID := "lease-act-" + uuid.New().String()

	_, err := b.db.ExecContext(ctx,
		`INSERT INTO activities (activity_id, instance_id, execution_id, event_type, queue, timestamp, schedule_event_id, visible_at, worker)
		 VALUES ($1, $2, $3, 0, '', NOW(), 0, NULL, $4)`,
		activityID, "instance-1", "execution-1", b.workerName)
	require.NoError(t, err)

	// Another worker now owns the activity; the original owner's lease was lost.
	_, err = b.db.ExecContext(ctx,
		`UPDATE activities SET worker = 'another-worker' WHERE activity_id = $1`, activityID)
	require.NoError(t, err)

	task := &engine.ActivityTask{
		ActivityID:       activityID,
		WorkflowInstance: core.NewWorkflowInstance("instance-1", "execution-1"),
	}
	err = b.ExtendActivityTask(ctx, task)
	require.ErrorIs(t, err, engine.ErrActivityLeaseLost)
}

// Test_PostgresBackend_LateCompleteAfterTerminateDoesNotResurrect reproduces a live bug:
// Terminate clears locked_until but leaves worker set; a heartbeat can then re-lock the
// terminated instance, and a late CompleteWorkflowTask matches and overwrites terminal
// state/history. Neither Extend nor Complete may touch a terminated instance.
func Test_PostgresBackend_LateCompleteAfterTerminateDoesNotResurrect(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("lease-term-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
	require.NoError(t, err)
	require.NotNil(t, task)

	termEvent := history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionTerminated,
		&history.WorkflowExecutionTerminatedAttributes{Reason: "test"})
	require.NoError(t, b.TerminateWorkflowInstance(ctx, instance, termEvent))

	// Simulate a heartbeat racing with termination. Whether or not it errors, it
	// must never re-lock the terminated instance.
	_ = b.ExtendWorkflowTask(ctx, task)

	finished := history.NewHistoryEvent(task.LastSequenceID+1, time.Now(),
		history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{})
	err = b.CompleteWorkflowTask(ctx, task, core.WorkflowInstanceStateFinished,
		[]*history.Event{finished}, nil, nil, nil)
	require.Error(t, err, "a late Complete must not overwrite a terminated workflow")

	var state int
	require.NoError(t, b.db.QueryRowContext(ctx,
		"SELECT state FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID).Scan(&state))
	require.Equal(t, int(core.WorkflowInstanceStateFinished), state)
}

// Test_PostgresBackend_CancelTerminalExecutionReturnsError reproduces a live bug:
// CancelWorkflowInstance with an explicit execution ID does not check the instance
// state, so cancelling an already-finished/terminated execution returns nil and
// leaves an orphan pending event that no worker will ever process.
func Test_PostgresBackend_CancelTerminalExecutionReturnsError(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("cancel-term-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	termEvent := history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionTerminated,
		&history.WorkflowExecutionTerminatedAttributes{Reason: "test"})
	require.NoError(t, b.TerminateWorkflowInstance(ctx, instance, termEvent))

	err := b.CancelWorkflowInstance(ctx, instance, history.NewWorkflowCancellationEvent(time.Now()))
	require.Error(t, err, "cancelling a terminal execution must return an error")

	var pending int
	require.NoError(t, b.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM pending_events WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID).Scan(&pending))
	require.Zero(t, pending, "cancelling a terminal execution must not leave orphan pending events")
}
