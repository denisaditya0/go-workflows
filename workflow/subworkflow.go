package workflow

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	a "github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
)

type SubWorkflowOptions struct {
	InstanceID string

	// Queue to use for the sub-workflow, if not set, the queue of the calling workflow will be used.
	Queue Queue

	RetryOptions RetryOptions
}

var (
	DefaultSubWorkflowRetryOptions = RetryOptions{
		// Disable retries by default for sub-workflows
		MaxAttempts: 1,
	}

	DefaultSubWorkflowOptions = SubWorkflowOptions{
		RetryOptions: DefaultSubWorkflowRetryOptions,
	}
)

// CreateSubWorkflowInstance creates a new sub-workflow instance of the given workflow.
func CreateSubWorkflowInstance[TResult any](ctx Context, options SubWorkflowOptions, workflow Workflow, args ...any) Future[TResult] {
	return WithRetries(ctx, options.RetryOptions, func(ctx Context, attempt int) Future[TResult] {
		return createSubWorkflowInstance[TResult](ctx, options, attempt, workflow, args...)
	})
}

func createSubWorkflowInstance[TResult any](ctx Context, options SubWorkflowOptions, _ int, wf Workflow, args ...any) Future[TResult] {
	f := sync.NewFuture[TResult]()

	// If the context is already canceled, return immediately.
	if ctx.Err() != nil {
		f.Set(*new(TResult), ctx.Err())
		return f
	}

	if options.Queue != "" {
		if err := core.ValidQueue(options.Queue); err != nil {
			f.Set(*new(TResult), fmt.Errorf("invalid queue %q: %w", options.Queue, err))
			return f
		}
	}

	// Check return type for function workflows before validating arguments.
	if _, ok := wf.(string); !ok {
		if err := a.ReturnTypeMatch[TResult](wf); err != nil {
			f.Set(*new(TResult), err)
			return f
		}
	}

	workflowName, err := validateWorkflowArgs(wf, args...)
	if err != nil {
		f.Set(*new(TResult), err)
		return f
	}
	if err := core.ValidateWorkflowName(workflowName); err != nil {
		f.Set(*new(TResult), err)
		return f
	}

	cv := contextvalue.Converter(ctx)
	inputs, err := encodeInputs(ctx, "subworkflow", args...)
	if err != nil {
		f.Set(*new(TResult), err)
		return f
	}

	wfState := workflowstate.WorkflowState(ctx)
	scheduleEventID := wfState.GetNextScheduleEventID()

	md, err := captureMetadata(ctx)
	if err != nil {
		f.Set(*new(TResult), err)
		return f
	}

	cmd := command.NewScheduleSubWorkflowCommand(
		scheduleEventID,
		wfState.Instance(),
		options.Queue,
		options.InstanceID,
		workflowName,
		inputs,
		md,
	)

	wfState.AddCommand(cmd)
	wfState.TrackFuture(scheduleEventID, workflowstate.AsDecodingSettable(cv, fmt.Sprintf("subworkflow:%s", workflowName), f))

	// Check if the channel is cancelable
	if c, cancelable := ctx.Done().(sync.CancelChannel); cancelable {
		cancelReceiver := &sync.Receiver[struct{}]{
			Receive: func(v struct{}, ok bool) {
				cmd.Cancel()
				if cmd.State() == command.CommandState_Canceled {
					// Remove the sub-workflow future from the workflow state and mark it as canceled if it hasn't already fired
					if fi, ok := f.(sync.FutureInternal[TResult]); ok {
						if !fi.Ready() {
							wfState.RemoveFuture(scheduleEventID)
							f.Set(*new(TResult), Canceled)
						}
					}
				}
			},
		}

		c.AddReceiveCallback(cancelReceiver)

		cmd.WhenDone(func() {
			c.RemoveReceiveCallback(cancelReceiver)
		})
	}

	return f
}
