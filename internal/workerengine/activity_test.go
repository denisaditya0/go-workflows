package workerengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/internal/activityengine"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestActivityTaskWorker_CompleteReturnsError verifies activity completion failures
// are surfaced to the worker rather than being swallowed as success.
func TestActivityTaskWorker_CompleteReturnsError(t *testing.T) {
	opts := engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default()))
	b := &mockbackend.MockBackend{}
	b.On("Options").Return(opts)
	b.On("CompleteActivityTask", mock.Anything, mock.Anything, mock.Anything).Return(assert.AnError)

	atw := &ActivityTaskWorker{backend: b}
	task := &engine.ActivityTask{
		ActivityID:       "act",
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
	}
	event := history.NewPendingEvent(time.Now(), history.EventType_ActivityCompleted, &history.ActivityCompletedAttributes{})

	err := atw.Complete(context.Background(), event, task)
	require.ErrorIs(t, err, assert.AnError)
}

// TestActivityTaskWorker_ExecuteCanceledContextReturnsCanceled verifies a canceled
// task context aborts without producing a spurious ActivityFailed event.
func TestActivityTaskWorker_ExecuteCanceledContextReturnsCanceled(t *testing.T) {
	opts := engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default()))
	b := &mockbackend.MockBackend{}
	b.On("Metrics").Return(opts.Metrics)

	r := registry.New()
	a := func(ctx context.Context) error { return ctx.Err() }
	require.NoError(t, r.RegisterActivity(a))
	ae := activityengine.NewExecutor(slog.Default(), opts.Converter, opts.ContextPropagators, r, nil)
	atw := &ActivityTaskWorker{backend: b, activityTaskExecutor: ae, logger: slog.Default()}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	task := &engine.ActivityTask{
		ID:               "id",
		ActivityID:       "id",
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{Name: fn.Name(a)}),
	}

	event, err := atw.Execute(ctx, task)
	require.Nil(t, event, "a canceled task must not produce an ActivityFailed event")
	require.ErrorIs(t, err, context.Canceled)
}

// TestActivityTaskWorker_PanicErrorPersistsWithoutStack verifies an activity
// panic keeps its stack in the log but not in the durable failure event.
func TestActivityTaskWorker_PanicErrorPersistsWithoutStack(t *testing.T) {
	atw := &ActivityTaskWorker{clock: clock.New(), logger: slog.Default()}

	event := atw.resultToEvent(7, nil, workflowerrors.NewPanicError("panic: boom"))

	a, ok := event.Attributes.(*history.ActivityFailedAttributes)
	require.True(t, ok)
	require.NotNil(t, a.Error)
	require.Empty(t, a.Error.Stacktrace, "stack traces must not be persisted")
	require.NotContains(t, a.Error.Message, "goroutine")
	require.Equal(t, int64(7), event.ScheduleEventID)
}
