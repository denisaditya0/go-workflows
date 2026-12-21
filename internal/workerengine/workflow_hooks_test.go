package workerengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestWorkflowTaskWorker_CompleteFiresHooks(t *testing.T) {
	b := &backend.MockBackend{}
	b.On("Metrics").Return(backend.DefaultOptions.Metrics)
	b.On("CompleteWorkflowTask",
		mock.Anything, mock.Anything, mock.Anything,
		mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).Return(nil)

	type observed struct {
		name string
		typ  history.EventType
	}
	var got []observed

	tw := &WorkflowTaskWorker{
		backend: b,
		logger:  slog.Default(),
		hooks: middleware.Hooks{
			middleware.HookFunc(func(_ context.Context, ev *middleware.Event) {
				got = append(got, observed{name: ev.WorkflowName, typ: ev.History.Type})
			}),
		},
	}

	task := &backend.WorkflowTask{
		Queue:            core.QueueDefault,
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
	}

	result := &executor.ExecutionResult{
		State:        core.WorkflowInstanceStateActive,
		WorkflowName: "my-workflow",
		Executed: []*history.Event{
			history.NewPendingEvent(time.Now(), history.EventType_TimerFired, &history.TimerFiredAttributes{}),
			history.NewPendingEvent(time.Now(), history.EventType_ActivityScheduled, &history.ActivityScheduledAttributes{Name: "act"}),
		},
	}

	require.NoError(t, tw.Complete(context.Background(), result, task))

	require.Equal(t, []observed{
		{name: "my-workflow", typ: history.EventType_TimerFired},
		{name: "my-workflow", typ: history.EventType_ActivityScheduled},
	}, got)

	b.AssertCalled(t, "CompleteWorkflowTask",
		mock.Anything, task, core.WorkflowInstanceStateActive,
		result.Executed, result.ActivityEvents, result.TimerEvents, result.WorkflowEvents)
}

func TestWorkflowTaskWorker_CompleteDoesNotFireHooksOnCommitError(t *testing.T) {
	b := &backend.MockBackend{}
	b.On("Metrics").Return(backend.DefaultOptions.Metrics)
	b.On("CompleteWorkflowTask",
		mock.Anything, mock.Anything, mock.Anything,
		mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).Return(assert.AnError)

	fired := false
	tw := &WorkflowTaskWorker{
		backend: b,
		logger:  slog.Default(),
		hooks: middleware.Hooks{
			middleware.HookFunc(func(context.Context, *middleware.Event) { fired = true }),
		},
	}

	task := &backend.WorkflowTask{WorkflowInstance: core.NewWorkflowInstance("instance", "execution")}
	result := &executor.ExecutionResult{
		State: core.WorkflowInstanceStateActive,
		Executed: []*history.Event{
			history.NewPendingEvent(time.Now(), history.EventType_TimerFired, &history.TimerFiredAttributes{}),
		},
	}

	require.Error(t, tw.Complete(context.Background(), result, task))
	require.False(t, fired, "hooks must not fire when the commit fails")
}
