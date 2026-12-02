package client

import (
	"context"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/workflow"
)

// TerminateWorkflowInstance force-stops a running workflow instance without running
// any of its code. Unlike CancelWorkflowInstance it does not require the workflow to
// cooperate, so it is the way to stop a stuck or misbehaving instance.
//
// reason is recorded on the WorkflowExecutionTerminated history event. Terminating an
// instance that is already terminal is a no-op. Returns backend.ErrNotSupported when
// the backend does not implement backend.WorkflowTerminator.
func (c *Client) TerminateWorkflowInstance(ctx context.Context, instance *workflow.Instance, reason string) error {
	terminator, ok := c.backend.(backend.WorkflowTerminator)
	if !ok {
		return backend.ErrNotSupported{Message: "terminating workflow instances"}
	}

	event := history.NewPendingEvent(
		c.clock.Now(),
		history.EventType_WorkflowExecutionTerminated,
		&history.WorkflowExecutionTerminatedAttributes{Reason: reason},
	)

	return terminator.TerminateWorkflowInstance(ctx, instance, event)
}
