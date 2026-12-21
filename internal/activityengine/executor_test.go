package activityengine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/stretchr/testify/require"
	"uuid"
)

func TestExecutor_ExecuteActivity(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes
		result func(t *testing.T, result payload.Payload, err error)
	}{
		{
			name: "unknown activity",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				return &history.ActivityScheduledAttributes{
					Name: "unknown",
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.Nil(t, result)
				require.Error(t, err)
				require.EqualError(t, err, "activity not found: activity not found")
			},
		},
		{
			name: "mismatched argument count",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				a := func(context.Context, int, int) error { return nil }
				require.NoError(t, r.RegisterActivity(a))

				return &history.ActivityScheduledAttributes{
					Name: fn.Name(a),
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.Nil(t, result)
				require.Error(t, err)
				require.EqualError(t, err, "converting activity inputs: mismatched argument count: expected 2, got 0")
			},
		},
		{
			name: "wrap error",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				a := func(context.Context, int) error {
					return errors.New("some error")
				}
				require.NoError(t, r.RegisterActivity(a))

				inputs, _ := args.ArgsToInputs(converter.DefaultConverter, 42)

				return &history.ActivityScheduledAttributes{
					Name:   fn.Name(a),
					Inputs: inputs,
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.Nil(t, result)
				require.Error(t, err)

				var expectedErr *workflowerrors.Error
				require.ErrorAs(t, err, &expectedErr)
			},
		},
		{
			name: "handle panic",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				a := func(context.Context, int) error {
					panic("activity panic")
				}
				require.NoError(t, r.RegisterActivity(a))

				inputs, _ := args.ArgsToInputs(converter.DefaultConverter, 42)

				return &history.ActivityScheduledAttributes{
					Name:   fn.Name(a),
					Inputs: inputs,
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.Nil(t, result)
				require.Error(t, err)

				var expectedErr *workflowerrors.Error
				require.ErrorAs(t, err, &expectedErr)
				e := err.(*workflowerrors.Error)
				require.Equal(t, "PanicError", e.Type)
			},
		},
		{
			name: "start-to-close timeout releases a hung activity",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				// Ignores ctx on purpose: the executor must still stop waiting.
				a := func(context.Context) error {
					time.Sleep(2 * time.Second)
					return nil
				}
				require.NoError(t, r.RegisterActivity(a))

				return &history.ActivityScheduledAttributes{
					Name:                fn.Name(a),
					StartToCloseTimeout: 20 * time.Millisecond,
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.Nil(t, result)
				require.Error(t, err)

				e, ok := err.(*workflowerrors.TimeoutError)
				require.True(t, ok, "expected *TimeoutError, got %T", err)
				require.Contains(t, e.Error(), "start-to-close")
			},
		},
		{
			name: "start-to-close timeout does not fire when activity is fast",
			setup: func(t *testing.T, r *registry.Registry) *history.ActivityScheduledAttributes {
				a := func(context.Context) (int, error) { return 7, nil }
				require.NoError(t, r.RegisterActivity(a))

				return &history.ActivityScheduledAttributes{
					Name:                fn.Name(a),
					StartToCloseTimeout: 5 * time.Second,
				}
			},
			result: func(t *testing.T, result payload.Payload, err error) {
				require.NoError(t, err)

				var got int
				require.NoError(t, converter.DefaultConverter.From(result, &got))
				require.Equal(t, 7, got)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := registry.New()
			attr := tt.setup(t, r)

			e := &Executor{
				logger:    slog.Default(),
				r:         r,
				converter: converter.DefaultConverter,
			}
			got, err := e.ExecuteActivity(context.Background(), &backend.ActivityTask{
				ID:               uuid.New().String(),
				WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
				Event:            history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled, attr),
			})
			tt.result(t, got, err)
		})
	}
}

// countingMetrics records counters only; it exists to assert the abandoned
// attempt metric without pulling in a metrics implementation.
type countingMetrics struct {
	mu     sync.Mutex
	counts map[string]int64
}

func (m *countingMetrics) Counter(name string, _ metrics.Tags, value int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		m.counts = make(map[string]int64)
	}
	m.counts[name] += value
}

func (m *countingMetrics) Distribution(string, metrics.Tags, float64) {}
func (m *countingMetrics) Gauge(string, metrics.Tags, int64)          {}
func (m *countingMetrics) Timing(string, metrics.Tags, time.Duration) {
}
func (m *countingMetrics) WithTags(metrics.Tags) metrics.Client { return m }

func (m *countingMetrics) value(name string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[name]
}

// TestExecutor_AbandonedAttemptIsCounted verifies a hung activity that outlives
// its deadline is logged and counted, since the goroutine cannot be stopped.
func TestExecutor_AbandonedAttemptIsCounted(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	hung := func(context.Context) error {
		<-release
		return nil
	}

	r := registry.New()
	require.NoError(t, r.RegisterActivity(hung))

	mc := &countingMetrics{}
	e := NewExecutor(slog.Default(), converter.DefaultConverter, nil, r, nil, WithMetrics(mc))

	_, err := e.ExecuteActivity(context.Background(), &backend.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:                fn.Name(hung),
				StartToCloseTimeout: 10 * time.Millisecond,
			}),
	})
	require.Error(t, err)
	require.Equal(t, int64(1), mc.value(metrickeys.ActivityTaskAbandoned))
}

// TestExecutor_ExecuteActivity_CanceledContextDoesNotRun verifies an activity is
// not invoked when the task context is already canceled (e.g. lease lost, drain).
func TestExecutor_ExecuteActivity_CanceledContextDoesNotRun(t *testing.T) {
	invoked := false
	a := func(context.Context) error {
		invoked = true
		return nil
	}
	r := registry.New()
	require.NoError(t, r.RegisterActivity(a))

	e := &Executor{
		logger:    slog.Default(),
		r:         r,
		converter: converter.DefaultConverter,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := e.ExecuteActivity(ctx, &backend.ActivityTask{
		ID:               uuid.New().String(),
		WorkflowInstance: core.NewWorkflowInstance("instanceID", "executionID"),
		Event: history.NewHistoryEvent(1, time.Now(), history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{Name: fn.Name(a)}),
	})

	require.ErrorIs(t, err, context.Canceled)
	require.False(t, invoked, "a canceled activity attempt must not start executing")
}
