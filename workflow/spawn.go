package workflow

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
)

// SpawnOptions configures a detached, top-level workflow launch via SpawnWorkflow.
type SpawnOptions struct {
	// InstanceID is the ID of the spawned workflow instance. It is required and must
	// be deterministic so the instance stays addressable (for signals and cancellation).
	InstanceID string

	// Queue to use for the spawned workflow. If not set, the queue is resolved by the
	// backend (same behavior as sub-workflows).
	Queue Queue
}

// SpawnWorkflow launches a new, detached, top-level workflow instance from within a
// running workflow.
//
// Unlike CreateSubWorkflowInstance, the spawned workflow:
//   - has no parent/child relationship (it is a root instance and shows as a top-level run),
//   - has no tracked future, so the caller cannot await its result and the calling
//     workflow will not fail the pending-futures check on completion,
//   - is not cancelled automatically when the calling workflow completes or is cancelled.
//
// The spawned workflow remains addressable by its InstanceID: it can be signalled and
// explicitly cancelled (e.g. via client.SignalWorkflow / client.CancelWorkflowInstance).
//
// InstanceID is required. If a workflow instance with the same InstanceID already exists,
// the backend rejects the duplicate and the existing instance is left running.
func SpawnWorkflow(ctx Context, options SpawnOptions, wf Workflow, args ...any) (*core.WorkflowInstance, error) {
	if err := core.ValidateInstanceID(options.InstanceID); err != nil {
		return nil, err
	}

	if options.Queue != "" {
		if err := core.ValidQueue(options.Queue); err != nil {
			return nil, fmt.Errorf("invalid queue %q: %w", options.Queue, err)
		}
	}

	// If the context is already canceled, do not spawn.
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	workflowName, err := validateWorkflowArgs(wf, args...)
	if err != nil {
		return nil, err
	}
	if err := core.ValidateWorkflowName(workflowName); err != nil {
		return nil, err
	}

	inputs, err := encodeInputs(ctx, "spawn workflow", args...)
	if err != nil {
		return nil, err
	}

	wfState := workflowstate.WorkflowState(ctx)

	// Consume a schedule event ID so replay ordering stays deterministic, matching the
	// sub-workflow path.
	scheduleEventID := wfState.GetNextScheduleEventID()

	md, err := captureMetadata(ctx)
	if err != nil {
		return nil, err
	}

	cmd := command.NewSpawnWorkflowCommand(
		scheduleEventID,
		options.Queue,
		options.InstanceID,
		workflowName,
		inputs,
		md,
	)

	wfState.AddCommand(cmd)
	// Intentionally NOT calling wfState.TrackFuture: the spawned workflow is detached and
	// has no future to await, which is what keeps the caller free of pending futures.

	return cmd.Instance, nil
}
