package workflow

import (
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/core"
	a "github.com/denisaditya0/go-workflows/internal/args"
	"github.com/denisaditya0/go-workflows/internal/command"
	"github.com/denisaditya0/go-workflows/internal/common/fn"
	"github.com/denisaditya0/go-workflows/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/internal/sync"
	"github.com/denisaditya0/go-workflows/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/internal/workflowstate"
)

type ActivityOptions struct {
	// Queue defines the activity queue this activity will be delivered to. By default, this inherits
	// the queue from the workflow instance.
	Queue core.Queue

	// RetryOptions defines how to retry the activity in case of failure.
	RetryOptions RetryOptions

	// StartToCloseTimeout bounds how long a single activity attempt may run. When
	// it elapses the attempt fails with a timeout error (which is retryable). The
	// activity's context is canceled at the deadline, so activities that honor
	// ctx.Done() stop promptly. Zero disables the timeout.
	StartToCloseTimeout time.Duration

	// ScheduleToCloseTimeout bounds the whole activity, including all retries and
	// backoff delays. When it elapses the workflow future fails with a timeout
	// error and any in-flight attempt is canceled. Enforced workflow-side, so it is
	// deterministic and replay-safe. Zero disables the timeout.
	ScheduleToCloseTimeout time.Duration

	// ScheduleToStartTimeout bounds how long an activity may wait in its queue
	// before a worker starts it. When it elapses the attempt fails with a retryable
	// timeout error instead of running. Zero disables the timeout.
	//
	// This catches the case a lease cannot: work that is never picked up because no
	// worker is consuming the queue, or the queue is rate limited or backed up.
	ScheduleToStartTimeout time.Duration
}

var DefaultActivityOptions = ActivityOptions{
	RetryOptions: DefaultRetryOptions,
}

// ExecuteActivity schedules the given activity to be executed
func ExecuteActivity[TResult any](ctx Context, options ActivityOptions, activity Activity, args ...any) Future[TResult] {
	// Compute the schedule-to-close deadline once, from the deterministic workflow
	// clock, and carry it into every attempt. Using a deadline rather than a timer
	// avoids a dangling timer and keeps the tester's time-travel behavior intact.
	var deadline time.Time
	if options.ScheduleToCloseTimeout > 0 {
		deadline = Now(ctx).Add(options.ScheduleToCloseTimeout)
	}

	retried := WithRetries(ctx, options.RetryOptions, func(ctx Context, attempt int) Future[TResult] {
		return executeActivity[TResult](ctx, options, attempt, deadline, activity, args...)
	})

	if deadline.IsZero() {
		return retried
	}

	// Report schedule-to-close explicitly once the budget is spent, instead of
	// surfacing the last attempt's start-to-close error.
	result := sync.NewFuture[TResult]()

	Go(ctx, func(ctx Context) {
		v, err := retried.Get(ctx)
		if err != nil && !Now(ctx).Before(deadline) {
			err = workflowerrors.NewTimeoutError(fmt.Sprintf(
				"activity exceeded its schedule-to-close timeout of %s", options.ScheduleToCloseTimeout))
		}

		result.Set(v, err)
	})

	return result
}

func executeActivity[TResult any](
	ctx Context,
	options ActivityOptions,
	attempt int,
	deadline time.Time,
	activity Activity,
	args ...any,
) Future[TResult] {
	f := sync.NewFuture[TResult]()

	if ctx.Err() != nil {
		f.Set(*new(TResult), ctx.Err())
		return f
	}

	// Bound this attempt by whichever is tighter: the configured start-to-close
	// timeout, or the remaining schedule-to-close budget.
	startToClose := options.StartToCloseTimeout
	if !deadline.IsZero() {
		remaining := deadline.Sub(Now(ctx))
		if remaining <= 0 {
			f.Set(*new(TResult), workflowerrors.NewTimeoutError(fmt.Sprintf(
				"activity exceeded its schedule-to-close timeout of %s", options.ScheduleToCloseTimeout)))
			return f
		}

		if startToClose <= 0 || remaining < startToClose {
			startToClose = remaining
		}
	}

	var name string

	// Check if activity is referred by name
	if activityName, ok := activity.(string); ok {
		name = activityName
	} else {
		// Check return type
		if err := a.ReturnTypeMatch[TResult](activity); err != nil {
			f.Set(*new(TResult), err)
			return f
		}

		// Check arguments
		if err := a.ParamsMatch(activity, args...); err != nil {
			f.Set(*new(TResult), err)
			return f
		}

		name = fn.Name(activity)
	}

	cv := contextvalue.Converter(ctx)
	inputs, err := encodeInputs(ctx, "activity", args...)
	if err != nil {
		f.Set(*new(TResult), err)
		return f
	}

	wfState := workflowstate.WorkflowState(ctx)
	scheduleEventID := wfState.GetNextScheduleEventID()

	metadata, err := captureMetadata(ctx)
	if err != nil {
		f.Set(*new(TResult), err)
		return f
	}

	cmd := command.NewScheduleActivityCommand(
		scheduleEventID, name, inputs, attempt, metadata, options.Queue,
		startToClose, options.ScheduleToCloseTimeout, options.ScheduleToStartTimeout)
	wfState.AddCommand(cmd)
	wfState.TrackFuture(scheduleEventID, workflowstate.AsDecodingSettable(cv, fmt.Sprintf("activity: %s", name), f))

	// Handle cancellation
	if d := ctx.Done(); d != nil {
		if c, ok := d.(sync.ChannelInternal[struct{}]); ok {
			if _, ok := c.ReceiveNonBlocking(); ok {
				// Workflow has been canceled, check if the activity has already been scheduled, no need to schedule otherwise
				if cmd.State() == command.CommandState_Pending {
					cmd.Done()
					wfState.RemoveFuture(scheduleEventID)
					f.Set(*new(TResult), Canceled)
				}
			}
		}
	}

	return f
}
