package engine

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

// HistoryPager is implemented by backends that can return a bounded page of a
// workflow instance's history. It is optional so Backend stays compatible.
type HistoryPager interface {
	// GetWorkflowInstanceHistoryPage returns at most limit events with
	// sequence_id > afterSequenceID (nil = from the beginning). limit <= 0 means
	// no limit.
	GetWorkflowInstanceHistoryPage(ctx context.Context, instance *core.WorkflowInstance, afterSequenceID *int64, limit int) ([]*history.Event, error)
}
