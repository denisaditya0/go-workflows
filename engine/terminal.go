package engine

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

// WorkflowTerminalEventReader is implemented by backends that can return only the
// latest terminal event (finished, continued-as-new, terminated, or canceled) for an
// instance.
//
// Result readers use it to fetch the outcome without loading the entire history. The
// returned event's result/error are the same ones a full history read would produce.
type WorkflowTerminalEventReader interface {
	// GetWorkflowInstanceTerminalEvent returns the most recent terminal event, or nil
	// if the instance has none yet.
	GetWorkflowInstanceTerminalEvent(ctx context.Context, instance *core.WorkflowInstance) (*history.Event, error)
}
