package activityengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/registry"
	wf "github.com/denisaditya0/go-workflows/v2/workflow"
)

type Executor struct {
	logger      *slog.Logger
	converter   converter.Converter
	propagators []wf.ContextPropagator
	r           *registry.Registry
	heartbeat   backend.ActivityHeartbeatRecorder
	metrics     metrics.Client
}

// Option configures an activity Executor.
type Option func(*Executor)

// WithMetrics attaches a metrics client. It is used to count abandoned attempts
// (see metrickeys.ActivityTaskAbandoned).
func WithMetrics(m metrics.Client) Option {
	return func(e *Executor) {
		e.metrics = m
	}
}

func NewExecutor(
	logger *slog.Logger,
	converter converter.Converter,
	propagators []wf.ContextPropagator,
	r *registry.Registry,
	heartbeat backend.ActivityHeartbeatRecorder,
	opts ...Option,
) *Executor {
	e := &Executor{
		logger:      logger,
		converter:   converter,
		propagators: propagators,
		r:           r,
		heartbeat:   heartbeat,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

func (e *Executor) ExecuteActivity(ctx context.Context, task *backend.ActivityTask) (payload.Payload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	a := task.Event.Attributes.(*history.ActivityScheduledAttributes)

	// Add activity state to context
	as := NewActivityState(
		task.Event.ID,
		a.Attempt,
		task.WorkflowInstance,
		e.logger)
	activityCtx := WithActivityState(ctx, as)

	if e.heartbeat != nil {
		as.Heartbeat = func(ctx context.Context, details any) error {
			p, err := e.converter.To(details)
			if err != nil {
				return fmt.Errorf("converting heartbeat details: %w", err)
			}

			return e.heartbeat.RecordActivityHeartbeat(ctx, task, p)
		}
	}

	for _, propagator := range e.propagators {
		var err error
		activityCtx, err = propagator.Extract(activityCtx, a.Metadata)
		if err != nil {
			return nil, workflowerrors.NewPermanentError(fmt.Errorf("extracting context from propagator: %w", err))
		}
	}

	// Bound a single attempt. The activity's context is canceled at the deadline,
	// so well-behaved activities stop; the select below ensures we stop waiting even
	// if the activity ignores cancellation.
	if a.StartToCloseTimeout > 0 {
		var cancel context.CancelFunc
		activityCtx, cancel = context.WithTimeout(activityCtx, a.StartToCloseTimeout)
		defer cancel()
	}

	// Refuse to start work that has already waited too long to be claimed. This is
	// the last point where queue wait is still meaningful: a lease protects a task
	// that was claimed, not one that was never picked up.
	if a.ScheduleToStartTimeout > 0 {
		scheduledAt := task.ScheduledAt
		if scheduledAt.IsZero() {
			scheduledAt = task.Event.Timestamp
		}

		if !scheduledAt.IsZero() {
			if waited := time.Since(scheduledAt); waited > a.ScheduleToStartTimeout {
				return nil, workflowerrors.NewTimeoutError(fmt.Sprintf(
					"activity %q waited %s in the queue, exceeding its schedule-to-start timeout of %s",
					a.Name, waited.Round(time.Millisecond), a.ScheduleToStartTimeout))
			}
		}
	}

	activity, err := e.r.GetActivity(a.Name)
	if err != nil {
		return nil, workflowerrors.NewPermanentError(fmt.Errorf("activity not found: %w", err))
	}

	activityFn := reflect.ValueOf(activity)
	if activityFn.Type().Kind() != reflect.Func {
		return nil, workflowerrors.NewPermanentError(errors.New("activity not a function"))
	}

	args, addContext, err := args.InputsToArgs(e.converter, activityFn, a.Inputs)
	if err != nil {
		return nil, workflowerrors.NewPermanentError(fmt.Errorf("converting activity inputs: %w", err))
	}

	// Do not invoke an activity whose attempt context is already canceled.
	if err := activityCtx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, workflowerrors.NewTimeoutError(fmt.Sprintf(
				"activity %q exceeded its start-to-close timeout of %s (attempt %d)",
				a.Name, a.StartToCloseTimeout, a.Attempt))
		}
		return nil, err
	}

	// Execute activity
	if addContext {
		args[0] = reflect.ValueOf(activityCtx)
	}

	done := make(chan struct{})
	var rv []reflect.Value

	go func() {
		// Recover any panic encountered during activity execution
		defer func() {
			if r := recover(); r != nil {
				err := workflowerrors.NewPanicError(fmt.Sprintf("panic: %v", r))
				rv = []reflect.Value{reflect.ValueOf(err)}
			}

			close(done)
		}()

		rv = activityFn.Call(args)
	}()

	select {
	case <-done:
	case <-activityCtx.Done():
		// Prefer a completion that raced the deadline.
		select {
		case <-done:
		default:
			// The activity goroutine is still running. Go has no way to stop it,
			// so the attempt is abandoned rather than canceled: count and log it
			// so a leaked goroutine or duplicate side effect is visible.
			if e.metrics != nil {
				e.metrics.Counter(metrickeys.ActivityTaskAbandoned,
					metrics.Tags{metrickeys.ActivityName: a.Name}, 1)
			}
			e.logger.Warn("activity attempt abandoned; it may still be running",
				"activity", a.Name,
				"attempt", a.Attempt,
				"reason", activityCtx.Err(),
			)

			if errors.Is(activityCtx.Err(), context.DeadlineExceeded) {
				return nil, workflowerrors.NewTimeoutError(fmt.Sprintf(
					"activity %q exceeded its start-to-close timeout of %s (attempt %d)",
					a.Name, a.StartToCloseTimeout, a.Attempt))
			}

			return nil, activityCtx.Err()
		}
	}

	if len(rv) < 1 || len(rv) > 2 {
		return nil, workflowerrors.NewPermanentError(
			errors.New("activity has to return either (error) or (<result>, error)"))
	}

	var result payload.Payload

	// Convert activity result to payload. We always expect at least an error
	if len(rv) > 1 {
		var err error
		result, err = e.converter.To(rv[0].Interface())
		if err != nil {
			return nil, workflowerrors.NewPermanentError(fmt.Errorf("converting activity result: %w", err))
		}
	}

	// Was an error returned?
	errResult := rv[len(rv)-1]
	if errResult.IsNil() {
		// No error from activity execution
		return result, nil
	}

	err, ok := errResult.Interface().(error)
	if !ok {
		return nil, workflowerrors.NewPermanentError(
			fmt.Errorf("activity error result does not satisfy error interface (%T): %v", errResult, errResult))
	}

	return result, workflowerrors.FromError(err)
}
