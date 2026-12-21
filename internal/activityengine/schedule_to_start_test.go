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
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/stretchr/testify/require"
)

func TestExecutor_ExecuteActivity_ScheduleToStartTimeout(t *testing.T) {
	ran := false

	activityFn := func() error {
		ran = true
		return nil
	}

	r := registry.New()
	require.NoError(t, r.RegisterActivity(activityFn))

	e := NewExecutor(slog.Default(), converter.DefaultConverter, nil, r, nil)

	_, err := e.ExecuteActivity(context.Background(), &engine.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		// Waited far longer than the budget.
		ScheduledAt: time.Now().Add(-time.Hour),
		Event: history.NewHistoryEvent(1, time.Now().Add(-time.Hour), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:                   fn.Name(activityFn),
				ScheduleToStartTimeout: time.Minute,
			}),
	})

	require.False(t, ran, "activity must not run after it exceeded its queue-wait budget")

	var timeoutErr *workflowerrors.TimeoutError
	require.ErrorAs(t, err, &timeoutErr)
	require.Contains(t, err.Error(), "schedule-to-start")
}

func TestExecutor_ExecuteActivity_ScheduleToStartWithinBudget(t *testing.T) {
	ran := false

	activityFn := func() error {
		ran = true
		return nil
	}

	r := registry.New()
	require.NoError(t, r.RegisterActivity(activityFn))

	e := NewExecutor(slog.Default(), converter.DefaultConverter, nil, r, nil)

	_, err := e.ExecuteActivity(context.Background(), &engine.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		ScheduledAt:      time.Now(),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:                   fn.Name(activityFn),
				ScheduleToStartTimeout: time.Minute,
			}),
	})

	require.NoError(t, err)
	require.True(t, ran)
}

func TestExecutor_ExecuteActivity_ScheduleToStartFallsBackToEventTimestamp(t *testing.T) {
	ran := false

	activityFn := func() error {
		ran = true
		return nil
	}

	r := registry.New()
	require.NoError(t, r.RegisterActivity(activityFn))

	e := NewExecutor(slog.Default(), converter.DefaultConverter, nil, r, nil)

	// No ScheduledAt: a backend that predates the field would only have the event
	// timestamp, so enforcement must still work.
	startedAt := time.Now().Add(-time.Hour)
	_, err := e.ExecuteActivity(context.Background(), &engine.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		Event: history.NewHistoryEvent(1, startedAt, history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:                   fn.Name(activityFn),
				ScheduleToStartTimeout: time.Minute,
			}),
	})

	require.False(t, ran)

	var timeoutErr *workflowerrors.TimeoutError
	require.ErrorAs(t, err, &timeoutErr)
}
