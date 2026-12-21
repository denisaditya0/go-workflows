package workflow

import (
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/signals"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
)

// NewSignalChannel returns a new signal channel.
func NewSignalChannel[T any](ctx Context, name string) Channel[T] {
	wfState := workflowstate.WorkflowState(ctx)
	return workflowstate.GetSignalChannel[T](ctx, wfState, name)
}

// SignalWorkflow sends a signal to another running workflow instance.
//
// The signal is delivered by a system-queue activity that calls
// client.SignalWorkflow, so the same trust model applies: any workflow can
// signal any other instance known by ID. See client.SignalWorkflow.
func SignalWorkflow[T any](ctx Context, instanceID string, name string, arg T) Future[any] {
	var a *signals.Activities
	return ExecuteActivity[any](ctx, ActivityOptions{
		RetryOptions: RetryOptions{
			MaxAttempts: 1,
		},
		Queue: core.QueueSystem,
	}, a.DeliverWorkflowSignal, instanceID, name, arg)
}
