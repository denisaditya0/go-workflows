package activityengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/stretchr/testify/require"
)

type recordingHeartbeat struct {
	task    *engine.ActivityTask
	details payload.Payload
	calls   int
}

func (r *recordingHeartbeat) RecordActivityHeartbeat(_ context.Context, task *engine.ActivityTask, details payload.Payload) error {
	r.task = task
	r.details = details
	r.calls++
	return nil
}

func TestExecutor_ExecuteActivity_Heartbeat(t *testing.T) {
	type progress struct {
		Done int `json:"done"`
	}

	activityFn := func(ctx context.Context) error {
		return GetActivityState(ctx).RecordHeartbeat(ctx, progress{Done: 7})
	}

	r := registry.New()
	require.NoError(t, r.RegisterActivity(activityFn))

	recorder := &recordingHeartbeat{}
	e := NewExecutor(slog.Default(), converter.DefaultConverter, nil, r, recorder)

	_, err := e.ExecuteActivity(context.Background(), &engine.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{Name: fn.Name(activityFn)}),
	})
	require.NoError(t, err)
	require.Equal(t, 1, recorder.calls)

	var got progress
	require.NoError(t, converter.DefaultConverter.From(recorder.details, &got))
	require.Equal(t, 7, got.Done)
}
