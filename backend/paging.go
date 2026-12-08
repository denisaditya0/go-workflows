package backend

import (
	"context"

	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/workflow"
)

// HistoryPager is implemented by backends that can return a bounded page of a
// workflow instance's history. It is optional so Backend stays compatible.
type HistoryPager interface {
	// GetWorkflowInstanceHistoryPage returns at most limit events with
	// sequence_id > afterSequenceID (nil = from the beginning). limit <= 0 means
	// no limit.
	GetWorkflowInstanceHistoryPage(ctx context.Context, instance *workflow.Instance, afterSequenceID *int64, limit int) ([]*history.Event, error)
}
