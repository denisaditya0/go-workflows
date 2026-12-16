package activityengine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/converter"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/args"
	"github.com/denisaditya0/go-workflows/internal/common/fn"
	"github.com/denisaditya0/go-workflows/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/registry"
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
