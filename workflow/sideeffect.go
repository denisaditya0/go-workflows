package workflow

import (
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
)

// SideEffect executes the given function and returns a future that will be resolved with the result of
// the function.
//
// In contrast to Activities, SideEffects are executed inline with the workflow code. They should only
// be used for short and inexpensive operations. For longer operations, consider using an Activity.
func SideEffect[TResult any](ctx Context, f func(ctx Context) TResult) Future[TResult] {
	future := sync.NewFuture[TResult]()

	if ctx.Err() != nil {
		future.Set(*new(TResult), ctx.Err())
		return future
	}

	wfState := workflowstate.WorkflowState(ctx)
	scheduleEventID := wfState.GetNextScheduleEventID()

	cv := contextvalue.Converter(ctx)
	wfState.TrackFuture(scheduleEventID, workflowstate.AsDecodingSettable(cv, "sideeffect", future))

	cmd := command.NewSideEffectCommand(scheduleEventID)
	wfState.AddCommand(cmd)

	if !Replaying(ctx) {
		// Execute side effect
		r := f(ctx)

		payload, err := cv.To(r)
		if err != nil {
			future.Set(*new(TResult), err)
			cmd.Done()
			wfState.RemoveFuture(scheduleEventID)
			return future
		}

		cmd.SetResult(payload)
		future.Set(r, nil)
		wfState.RemoveFuture(scheduleEventID)
	}

	return future
}
