package engine

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

// WorkflowTerminator is implemented by backends that can force-stop a running
// workflow instance.
//
// Cancellation is cooperative — a workflow that never yields or ignores it keeps
// running. Termination transitions the instance to a terminal state without running
// any workflow code, discards its queued work, and appends the given
// WorkflowExecutionTerminated event to history so readers see the outcome.
//
// This is an optional capability rather than a method on Backend so existing
// backends and mocks keep compiling; callers should type-assert for it.
type WorkflowTerminator interface {
	TerminateWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error
}
