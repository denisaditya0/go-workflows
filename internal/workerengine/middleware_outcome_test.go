package workerengine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	im "github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/internal/metricstest"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/stretchr/testify/require"
)

// noNextMiddleware violates the contract by returning without calling next.
type noNextMiddleware struct {
	middleware.MiddlewareBase
}

func (noNextMiddleware) ExecuteActivity(context.Context, *middleware.ActivityTaskParams, func(context.Context) error) error {
	return nil
}

func (noNextMiddleware) ExecuteWorkflowTask(context.Context, *middleware.WorkflowTaskParams, func(context.Context) error) error {
	return nil
}

// captureActivityErr records the outcome middleware observes after next.
type captureActivityErr struct {
	middleware.MiddlewareBase

	seen *error
}

func (c *captureActivityErr) ExecuteActivity(ctx context.Context, params *middleware.ActivityTaskParams, next func(context.Context) error) error {
	err := next(ctx)
	*c.seen = params.Err
	return err
}

// failureRecordingBackend counts workflow task failures (the quarantine path).
type failureRecordingBackend struct {
	*mockbackend.MockBackend

	failures int
}

func (b *failureRecordingBackend) RecordWorkflowTaskFailure(context.Context, *engine.WorkflowTask) (bool, error) {
	b.failures++
	return false, nil
}

func newMiddlewareTestBackend() *mockbackend.MockBackend {
	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithMaxWorkflowTaskAttempts(10)))
	b.On("Metrics").Return(im.NewNoopMetricsClient())

	return b
}

func testWorkflowTask() *engine.WorkflowTask {
	return &engine.WorkflowTask{
		ID:               "task",
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		NewEvents: []*history.Event{
			history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{
				Name:  "workflow",
				Queue: core.QueueDefault,
			}),
		},
	}
}

func failingActivity(context.Context) error {
	return errors.New("boom")
}

func testActivityTask() *engine.ActivityTask {
	return &engine.ActivityTask{
		ID:               "task",
		Queue:            core.QueueDefault,
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled, &history.ActivityScheduledAttributes{
			Name:  "failingActivity",
			Queue: core.QueueDefault,
		}),
	}
}

// TestWorkflowTaskWorker_MiddlewareShortCircuit verifies a middleware that does
// not call next aborts the attempt without counting a workflow failure or
// quarantining the instance.
func TestWorkflowTaskWorker_MiddlewareShortCircuit(t *testing.T) {
	b := &failureRecordingBackend{MockBackend: newMiddlewareTestBackend()}
	wtw := &WorkflowTaskWorker{
		backend:     b,
		logger:      slog.Default(),
		middlewares: middleware.Middlewares{noNextMiddleware{}},
	}

	_, err := wtw.Execute(context.Background(), testWorkflowTask())
	require.ErrorIs(t, err, middleware.ErrShortCircuit)
	require.Zero(t, b.failures, "a middleware contract violation must not count toward quarantine")
}

// TestActivityTaskWorker_MiddlewareShortCircuit verifies the activity path reports
// the same sentinel instead of a generic error.
func TestActivityTaskWorker_MiddlewareShortCircuit(t *testing.T) {
	atw := &ActivityTaskWorker{
		backend:     newMiddlewareTestBackend(),
		clock:       clock.New(),
		logger:      slog.Default(),
		middlewares: middleware.Middlewares{noNextMiddleware{}},
	}

	_, err := atw.Execute(context.Background(), testActivityTask())
	require.ErrorIs(t, err, middleware.ErrShortCircuit)
}

// TestActivityTaskWorker_MiddlewareSeesFailure verifies the outcome is visible to
// middleware: a failed activity is converted to an ActivityFailed event, but the
// error is reported on the params rather than swallowed.
func TestActivityTaskWorker_MiddlewareSeesFailure(t *testing.T) {
	reg := registry.New()
	require.NoError(t, reg.RegisterActivity(failingActivity))

	rec := metricstest.New()
	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithMaxWorkflowTaskAttempts(10)))
	b.On("Metrics").Return(rec)

	worker := NewActivityWorker(b, reg, clock.New(), WorkerOptions{
		Queues: []core.Queue{core.QueueDefault},
	})
	atw, ok := worker.tw.(*ActivityTaskWorker)
	require.True(t, ok)

	var seen error
	atw.middlewares = middleware.Middlewares{&captureActivityErr{seen: &seen}}

	event, err := atw.Execute(context.Background(), testActivityTask())
	if err != nil {
		t.Fatalf("executing activity task: %v", err)
	}
	require.NotNil(t, event)
	require.Equal(t, history.EventType_ActivityFailed, event.Type)
	require.ErrorContains(t, seen, "boom")
	require.Equal(t, 1, rec.Count(metrickeys.KindCounter, metrickeys.ActivityTaskFailed),
		"activity failures must be counted, not only converted to an event")
}
