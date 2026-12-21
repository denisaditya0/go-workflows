package workflowengine

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/registry"
	wf "github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

func activityWithScheduleToCloseOptions() wf.ActivityOptions {
	return wf.ActivityOptions{
		RetryOptions: wf.RetryOptions{
			MaxAttempts:        3,
			FirstRetryInterval: time.Second,
			BackoffCoefficient: 1,
		},
		ScheduleToCloseTimeout: time.Minute,
	}
}

func findEvent(events []*history.Event, eventType history.EventType, scheduleEventID int64) *history.Event {
	for _, e := range events {
		if e.Type == eventType && e.ScheduleEventID == scheduleEventID {
			return e
		}
	}
	return nil
}

func lastSequenceID(events []*history.Event) int64 {
	var last int64
	for _, e := range events {
		if e.SequenceID > last {
			last = e.SequenceID
		}
	}
	return last
}

func Test_ActivityScheduleToClose_TimerResolvesNeverCompletingActivity(t *testing.T) {
	r := registry.New()
	i := core.NewWorkflowInstance(uuid.New().String(), "executionID")
	hp := &testHistoryProvider{}
	e, err := newExecutor(r, i, hp)
	require.NoError(t, err)
	t.Cleanup(e.Close)

	workflow := func(ctx wf.Context) error {
		_, err := wf.ExecuteActivity[int](
			ctx,
			activityWithScheduleToCloseOptions(),
			activity1,
			42,
		).Get(ctx)
		return err
	}
	r.RegisterWorkflow(workflow)
	r.RegisterActivity(activity1)

	res1, err := e.ExecuteTask(context.Background(), startWorkflowTask(i.InstanceID, workflow))
	require.NoError(t, err)
	require.False(t, e.workflow.Completed())
	require.NoError(t, e.workflow.err)

	cmds := e.workflowState.Commands()
	require.Len(t, cmds, 2)
	require.IsType(t, &command.ScheduleActivityCommand{}, cmds[0])
	require.EqualValues(t, 1, cmds[0].ID())
	require.IsType(t, &command.ScheduleTimerCommand{}, cmds[1])
	require.EqualValues(t, -1, cmds[1].ID())

	activityID, timerID := cmds[0].ID(), cmds[1].ID()

	require.NotNil(t, findEvent(res1.Executed, history.EventType_ActivityScheduled, 1))
	require.NotNil(t, findEvent(res1.Executed, history.EventType_TimerScheduled, -1))
	require.Len(t, res1.TimerEvents, 1)
	timerFired := res1.TimerEvents[0]
	require.Equal(t, history.EventType_TimerFired, timerFired.Type)
	require.EqualValues(t, -1, timerFired.ScheduleEventID)

	res2, err := e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{timerFired},
		lastSequenceID(res1.Executed),
	))
	require.NoError(t, err)
	require.True(t, e.workflow.Completed())
	require.Error(t, e.workflow.err)
	require.Contains(t, e.workflow.err.Error(), "schedule-to-close timeout")
	require.Equal(t, core.WorkflowInstanceStateFinished, res2.State)
	require.False(t, e.workflowState.HasPendingFutures())

	// Both commands are resolved and pruned; the abandoned attempt is remembered
	// by schedule event ID so a late completion is ignored.
	require.Nil(t, e.workflowState.CommandByScheduleEventID(activityID))
	require.Nil(t, e.workflowState.CommandByScheduleEventID(timerID))
	require.True(t, e.workflowState.IsAbandoned(activityID))
}

func Test_ActivityScheduleToClose_NormalCompletionCancelsTimer(t *testing.T) {
	r := registry.New()
	i := core.NewWorkflowInstance(uuid.New().String(), "executionID")
	hp := &testHistoryProvider{}
	e, err := newExecutor(r, i, hp)
	require.NoError(t, err)
	t.Cleanup(e.Close)

	workflow := func(ctx wf.Context) error {
		_, err := wf.ExecuteActivity[int](
			ctx,
			activityWithScheduleToCloseOptions(),
			activity1,
			42,
		).Get(ctx)
		return err
	}
	r.RegisterWorkflow(workflow)
	r.RegisterActivity(activity1)

	res1, err := e.ExecuteTask(context.Background(), startWorkflowTask(i.InstanceID, workflow))
	require.NoError(t, err)
	cmds := e.workflowState.Commands()
	require.Len(t, cmds, 2)

	result, err := converter.DefaultConverter.To(42)
	require.NoError(t, err)
	completedEvent := history.NewPendingEvent(
		time.Now(),
		history.EventType_ActivityCompleted,
		&history.ActivityCompletedAttributes{Result: result},
		history.ScheduleEventID(1),
	)

	res2, err := e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{completedEvent},
		lastSequenceID(res1.Executed),
	))
	require.NoError(t, err)
	require.NoError(t, e.workflow.err)
	require.True(t, e.workflow.Completed())
	require.Equal(t, core.WorkflowInstanceStateFinished, res2.State)
	require.False(t, e.workflowState.HasPendingFutures())

	canceled := findEvent(res2.Executed, history.EventType_TimerCanceled, -1)
	require.NotNil(t, canceled, "timer must be canceled when activity completes")
	require.Empty(t, res2.TimerEvents)
	require.Equal(t, command.CommandState_Canceled, cmds[1].State())
}

func Test_ActivityScheduleToClose_LateCompletionIgnoredAndReplays(t *testing.T) {
	r := registry.New()
	i := core.NewWorkflowInstance(uuid.New().String(), "executionID")
	hp := &testHistoryProvider{}
	e, err := newExecutor(r, i, hp)
	require.NoError(t, err)
	t.Cleanup(e.Close)

	var gotErr error
	workflow := func(ctx wf.Context) error {
		_, err := wf.ExecuteActivity[int](
			ctx,
			activityWithScheduleToCloseOptions(),
			activity1,
			42,
		).Get(ctx)
		gotErr = err

		wf.NewSignalChannel[string](ctx, "done").Receive(ctx)
		return err
	}
	r.RegisterWorkflow(workflow)
	r.RegisterActivity(activity1)

	res1, err := e.ExecuteTask(context.Background(), startWorkflowTask(i.InstanceID, workflow))
	require.NoError(t, err)
	require.Len(t, res1.TimerEvents, 1)
	timerFired := res1.TimerEvents[0]

	// Fire the schedule-to-close timer; the activity is still in flight.
	res2, err := e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{timerFired},
		lastSequenceID(res1.Executed),
	))
	require.NoError(t, err)
	require.Error(t, gotErr)
	require.Contains(t, gotErr.Error(), "schedule-to-close timeout")
	require.False(t, e.workflow.Completed())
	require.False(t, e.workflowState.HasPendingFutures())
	require.True(t, e.workflowState.IsAbandoned(1), "the abandoned attempt is tombstoned by schedule event ID")
	require.Nil(t, e.workflowState.CommandByScheduleEventID(1), "resolved commands are pruned")

	// A late activity completion must be absorbed without failing the task.
	result, err := converter.DefaultConverter.To(42)
	require.NoError(t, err)
	lateCompleted := history.NewPendingEvent(
		time.Now(),
		history.EventType_ActivityCompleted,
		&history.ActivityCompletedAttributes{Result: result},
		history.ScheduleEventID(1),
	)
	res3, err := e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{lateCompleted},
		lastSequenceID(res2.Executed),
	))
	require.NoError(t, err)
	require.False(t, e.workflow.Completed())
	require.False(t, e.workflowState.HasPendingFutures())
	require.Error(t, gotErr)

	// Finish the workflow via signal.
	signalArg, err := converter.DefaultConverter.To("done")
	require.NoError(t, err)
	signalEvent := history.NewPendingEvent(
		time.Now(),
		history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{Name: "done", Arg: signalArg},
	)
	_, err = e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{signalEvent},
		lastSequenceID(res3.Executed),
	))
	require.NoError(t, err)
	require.True(t, e.workflow.Completed())
	require.Error(t, e.workflow.err)
	require.Contains(t, e.workflow.err.Error(), "schedule-to-close timeout")

	// Replay the entire history (including the late completion) on a fresh
	// executor and deliver the signal as a new event.
	historyEvents := make([]*history.Event, 0, len(res1.Executed)+len(res2.Executed)+len(res3.Executed))
	historyEvents = append(historyEvents, res1.Executed...)
	historyEvents = append(historyEvents, res2.Executed...)
	historyEvents = append(historyEvents, res3.Executed...)

	r2 := registry.New()
	r2.RegisterWorkflow(workflow)
	r2.RegisterActivity(activity1)
	hp2 := &testHistoryProvider{history: historyEvents}
	e2, err := newExecutor(r2, i, hp2)
	require.NoError(t, err)
	t.Cleanup(e2.Close)

	gotErr = nil
	replaySignalArg, err := converter.DefaultConverter.To("done")
	require.NoError(t, err)
	replaySignal := history.NewPendingEvent(
		time.Now(),
		history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{Name: "done", Arg: replaySignalArg},
	)
	_, err = e2.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{replaySignal},
		lastSequenceID(historyEvents),
	))
	require.NoError(t, err)
	require.True(t, e2.workflow.Completed())
	require.Error(t, e2.workflow.err)
	require.Contains(t, e2.workflow.err.Error(), "schedule-to-close timeout")
	require.Error(t, gotErr)
	require.Contains(t, gotErr.Error(), "schedule-to-close timeout")
}

func Test_ActivityScheduleToClose_OldHistoryReplaysWithoutTimerEvents(t *testing.T) {
	r := registry.New()
	i := core.NewWorkflowInstance(uuid.New().String(), "executionID")

	workflow := func(ctx wf.Context) (int, error) {
		return wf.ExecuteActivity[int](
			ctx,
			activityWithScheduleToCloseOptions(),
			activity1,
			42,
		).Get(ctx)
	}
	r.RegisterWorkflow(workflow)
	r.RegisterActivity(activity1)

	inputs, err := converter.DefaultConverter.To(42)
	require.NoError(t, err)
	result, err := converter.DefaultConverter.To(42)
	require.NoError(t, err)

	// History recorded before workflow-side activity timers existed: no
	// TimerScheduled/TimerFired/TimerCanceled events at all.
	now := time.Now()
	hp := &testHistoryProvider{history: []*history.Event{
		history.NewHistoryEvent(
			1,
			now,
			history.EventType_WorkflowTaskStarted,
			&history.WorkflowTaskStartedAttributes{},
		),
		history.NewHistoryEvent(
			2,
			now,
			history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{
				Name:   fn.Name(workflow),
				Inputs: []payload.Payload{},
			},
		),
		history.NewHistoryEvent(
			3,
			now,
			history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:   "activity1",
				Inputs: []payload.Payload{inputs},
			},
			history.ScheduleEventID(1),
		),
		history.NewHistoryEvent(
			4,
			now,
			history.EventType_ActivityCompleted,
			&history.ActivityCompletedAttributes{Result: result},
			history.ScheduleEventID(1),
		),
	}}

	e, err := newExecutor(r, i, hp)
	require.NoError(t, err)
	t.Cleanup(e.Close)

	res, err := e.ExecuteTask(context.Background(), continueTask(i.InstanceID, nil, 4))
	require.NoError(t, err)
	require.NoError(t, e.workflow.err)
	require.True(t, e.workflow.Completed())
	require.Equal(t, core.WorkflowInstanceStateFinished, res.State)
	require.False(t, e.workflowState.HasPendingFutures())

	require.Nil(t, findEvent(res.Executed, history.EventType_TimerScheduled, -1))
	require.Nil(t, findEvent(res.Executed, history.EventType_TimerFired, -1))
	require.Nil(t, findEvent(res.Executed, history.EventType_TimerCanceled, -1))
}

func Test_ActivityScheduleToClose_ContextCancelReturnsCanceled(t *testing.T) {
	r := registry.New()
	i := core.NewWorkflowInstance(uuid.New().String(), "executionID")
	hp := &testHistoryProvider{}
	e, err := newExecutor(r, i, hp)
	require.NoError(t, err)
	t.Cleanup(e.Close)

	var getErr error
	workflow := func(ctx wf.Context) error {
		tctx, cancel := wf.WithCancel(ctx)
		f := wf.ExecuteActivity[int](
			tctx,
			activityWithScheduleToCloseOptions(),
			activity1,
			42,
		)

		wf.NewSignalChannel[string](ctx, "cancel").Receive(ctx)
		cancel()

		_, getErr = f.Get(ctx)
		return getErr
	}
	r.RegisterWorkflow(workflow)
	r.RegisterActivity(activity1)

	res1, err := e.ExecuteTask(context.Background(), startWorkflowTask(i.InstanceID, workflow))
	require.NoError(t, err)

	signalArg, err := converter.DefaultConverter.To("cancel")
	require.NoError(t, err)
	cancelEvent := history.NewPendingEvent(
		time.Now(),
		history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{Name: "cancel", Arg: signalArg},
	)
	res2, err := e.ExecuteTask(context.Background(), continueTask(
		i.InstanceID,
		[]*history.Event{cancelEvent},
		lastSequenceID(res1.Executed),
	))
	require.NoError(t, err)
	require.True(t, e.workflow.Completed())
	require.Error(t, e.workflow.err)
	require.EqualError(t, e.workflow.err, "context canceled")
	require.EqualError(t, getErr, "context canceled")
	require.Equal(t, core.WorkflowInstanceStateFinished, res2.State)
	require.False(t, e.workflowState.HasPendingFutures())
	require.NotNil(t, findEvent(res2.Executed, history.EventType_TimerCanceled, -1))
}
