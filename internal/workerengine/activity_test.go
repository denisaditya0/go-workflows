package workerengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/converter"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/activityengine"
	"github.com/denisaditya0/go-workflows/internal/common/fn"
	"github.com/denisaditya0/go-workflows/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestActivityTaskWorker_CompleteReturnsError verifies activity completion failures
// are surfaced to the worker rather than being swallowed as success.
func TestActivityTaskWorker_CompleteReturnsError(t *testing.T) {
	opts := backend.ApplyOptions(backend.WithConverter(converter.DefaultConverter), backend.WithLogger(slog.Default()))
	b := &backend.MockBackend{}
	b.On("Options").Return(opts)
	b.On("CompleteActivityTask", mock.Anything, mock.Anything, mock.Anything).Return(assert.AnError)

	atw := &ActivityTaskWorker{backend: b}
	task := &backend.ActivityTask{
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
	opts := backend.ApplyOptions(backend.WithConverter(converter.DefaultConverter), backend.WithLogger(slog.Default()))
	b := &backend.MockBackend{}
	b.On("Metrics").Return(opts.Metrics)

	r := registry.New()
	a := func(ctx context.Context) error { return ctx.Err() }
	require.NoError(t, r.RegisterActivity(a))
	ae := activityengine.NewExecutor(slog.Default(), opts.Converter, opts.ContextPropagators, r, nil)
	atw := &ActivityTaskWorker{backend: b, activityTaskExecutor: ae, logger: slog.Default()}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	task := &backend.ActivityTask{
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
