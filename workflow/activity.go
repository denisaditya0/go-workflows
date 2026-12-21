package workflow

import (
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	a "github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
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
	// error and any in-flight attempt is canceled. Zero disables the timeout.
	//
	// In the production engine this is enforced by a workflow-side timer, so the
	// future resolves even if no worker ever picks the activity up or a result
	// never arrives. (The tester keeps a deadline-based path for mock-clock
	// determinism.)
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

// activityAttempt is the per-attempt handle tracked by ExecuteActivity so a
// schedule-to-close timeout can abandon the in-flight attempt.
type activityAttempt[T any] struct {
	scheduleEventID int64
	future          sync.SettableFuture[T]
	cmd             *command.ScheduleActivityCommand
}

func scheduleToCloseTimeoutError(timeout time.Duration) error {
	return workflowerrors.NewTimeoutError(fmt.Sprintf(
		"activity exceeded its schedule-to-close timeout of %s", timeout))
}

// ExecuteActivity schedules the given activity to be executed
func ExecuteActivity[TResult any](ctx Context, options ActivityOptions, activity Activity, args ...any) Future[TResult] {
	// Compute the schedule-to-close deadline once, from the deterministic workflow
	// clock, and carry it into every attempt.
	var deadline time.Time
	if options.ScheduleToCloseTimeout > 0 {
		deadline = Now(ctx).Add(options.ScheduleToCloseTimeout)
	}

	wfState := workflowstate.WorkflowState(ctx)

	// Enforce ScheduleToClose with a workflow-side timer in the production engine
	// (so a never-started/never-returning activity still resolves), while keeping
	// the tester's deadline-based path deterministic under its mock clock.
	if !deadline.IsZero() && wfState.ActivityTimeoutTimers() {
		return executeActivityWithTimeoutTimer[TResult](ctx, wfState, options, deadline, activity, args...)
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
			err = scheduleToCloseTimeoutError(options.ScheduleToCloseTimeout)
		}

		result.Set(v, err)
	})

	return result
}

func executeActivityWithTimeoutTimer[TResult any](
	ctx Context,
	wfState *workflowstate.WfState,
	options ActivityOptions,
	deadline time.Time,
	activity Activity,
	args ...any,
) Future[TResult] {
	retryCtx, cancelRetry := WithCancel(ctx)

	var current *activityAttempt[TResult]
	retried := WithRetries(retryCtx, options.RetryOptions, func(ctx Context, attempt int) Future[TResult] {
		attemptFuture, attemptHandle := executeActivityTracked[TResult](ctx, options, attempt, deadline, activity, args...)
		current = attemptHandle
		return attemptFuture
	})

	// If no activity command was scheduled (validation error, canceled context, or
	// an already-exhausted budget), there is nothing for a timer to abandon; wait
	// for the retry future with the same deadline substitution as before.
	if current == nil || current.scheduleEventID == 0 {
		result := sync.NewFuture[TResult]()
		Go(ctx, func(ctx Context) {
			v, err := retried.Get(ctx)
			if err != nil && !Now(ctx).Before(deadline) {
				err = scheduleToCloseTimeoutError(options.ScheduleToCloseTimeout)
			}
			cancelRetry()
			result.Set(v, err)
		})
		return result
	}

	// Use a synthetic negative schedule event ID derived from the first attempt's
	// ID. This timer must not consume the sequential schedule event counter, or
	// histories recorded before the timer existed would replay with shifted IDs.
	timerID := -current.scheduleEventID

	timerFuture := sync.NewFuture[any]()
	timerCmd := command.NewScheduleTimerCommand(timerID, deadline, "Activity-ScheduleToClose")
	wfState.AddCommand(timerCmd)
	wfState.TrackFuture(
		timerID,
		workflowstate.AsDecodingSettable(
			contextvalue.Converter(ctx),
			fmt.Sprintf("activity schedule-to-close timeout: %s", options.ScheduleToCloseTimeout),
			timerFuture,
		),
	)

	timerCtx, cancelTimer := WithCancel(ctx)
	cancelable, isCancelable := timerCtx.Done().(sync.CancelChannel)
	var cancelReceiver *sync.Receiver[struct{}]
	cancelReceiver = &sync.Receiver[struct{}]{
		Receive: func(v struct{}, ok bool) {
			timerCmd.Cancel()
			if isCancelable {
				cancelable.RemoveReceiveCallback(cancelReceiver)
			}

			if fi, ok := timerFuture.(sync.FutureInternal[any]); ok && !fi.Ready() {
				wfState.RemoveFuture(timerID)
				timerFuture.Set(nil, Canceled)
			}
		},
	}
	if isCancelable {
		cancelable.AddReceiveCallback(cancelReceiver)
		timerCmd.WhenDone(func() {
			cancelable.RemoveReceiveCallback(cancelReceiver)
		})
	}

	result := sync.NewFuture[TResult]()
	Go(ctx, func(ctx Context) {
		Select(ctx,
			Await(retried, func(ctx Context, f Future[TResult]) {
				v, err := f.Get(ctx)
				if err != nil && !Now(ctx).Before(deadline) {
					err = scheduleToCloseTimeoutError(options.ScheduleToCloseTimeout)
				}
				result.Set(v, err)
				cancelTimer()
				cancelRetry()
			}),
			Await(timerFuture, func(ctx Context, f Future[any]) {
				_, err := f.Get(ctx)
				if err != nil {
					// The activity timer was canceled (for example because the
					// workflow context was canceled) rather than fired. Propagate
					// the cancellation and abandon the in-flight attempt.
					abandonActivityAttempt(wfState, current, err)
					result.Set(*new(TResult), err)
					cancelRetry()
					cancelTimer()
					return
				}

				timeoutErr := scheduleToCloseTimeoutError(options.ScheduleToCloseTimeout)
				abandonActivityAttempt(wfState, current, timeoutErr)
				result.Set(*new(TResult), timeoutErr)
				cancelRetry()
				cancelTimer()
			}),
		)
	})

	return result
}

// abandonActivityAttempt resolves the in-flight attempt's future with the timeout
// error and marks its command done, so the retry coroutine stops and late
// activity completion/failure events are ignored deterministically.
func abandonActivityAttempt[TResult any](wfState *workflowstate.WfState, a *activityAttempt[TResult], timeoutErr error) {
	if a == nil || a.scheduleEventID == 0 || a.future == nil || a.future.HasValue() {
		return
	}

	wfState.RemoveFuture(a.scheduleEventID)
	wfState.MarkAbandoned(a.scheduleEventID)
	if a.cmd != nil {
		a.cmd.Abandon()
	}
	a.future.Set(*new(TResult), timeoutErr)
}

func executeActivity[TResult any](
	ctx Context,
	options ActivityOptions,
	attempt int,
	deadline time.Time,
	activity Activity,
	args ...any,
) Future[TResult] {
	f, _ := executeActivityTracked[TResult](ctx, options, attempt, deadline, activity, args...)
	return f
}

func executeActivityTracked[TResult any](
	ctx Context,
	options ActivityOptions,
	attempt int,
	deadline time.Time,
	activity Activity,
	args ...any,
) (Future[TResult], *activityAttempt[TResult]) {
	f := sync.NewFuture[TResult]()
	early := &activityAttempt[TResult]{future: f}

	if ctx.Err() != nil {
		f.Set(*new(TResult), ctx.Err())
		return f, early
	}

	// Bound this attempt by whichever is tighter: the configured start-to-close
	// timeout, or the remaining schedule-to-close budget.
	startToClose := options.StartToCloseTimeout
	if !deadline.IsZero() {
		remaining := deadline.Sub(Now(ctx))
		if remaining <= 0 {
			f.Set(*new(TResult), scheduleToCloseTimeoutError(options.ScheduleToCloseTimeout))
			return f, early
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
			return f, early
		}

		// Check arguments
		if err := a.ParamsMatch(activity, args...); err != nil {
			f.Set(*new(TResult), err)
			return f, early
		}

		name = fn.Name(activity)
	}

	cv := contextvalue.Converter(ctx)
	inputs, err := encodeInputs(ctx, "activity", args...)
	if err != nil {
		f.Set(*new(TResult), err)
		return f, early
	}

	wfState := workflowstate.WorkflowState(ctx)
	scheduleEventID := wfState.GetNextScheduleEventID()

	metadata, err := captureMetadata(ctx)
	if err != nil {
		f.Set(*new(TResult), err)
		return f, early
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

	return f, &activityAttempt[TResult]{
		scheduleEventID: scheduleEventID,
		future:          f,
		cmd:             cmd,
	}
}
