package diag

import (
	"context"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
)

// HistoryPage returns at most limit events for an instance, using the backend's
// paged query when available. limit <= 0 means no limit.
func HistoryPage(ctx context.Context, b Backend, instance *core.WorkflowInstance, limit int) ([]*history.Event, error) {
	if pager, ok := b.(backend.HistoryPager); ok {
		return pager.GetWorkflowInstanceHistoryPage(ctx, instance, nil, limit)
	}

	events, err := b.GetWorkflowInstanceHistory(ctx, instance, nil)
	if err != nil {
		return nil, err
	}
	if limit > 0 && len(events) > limit {
		events = events[:limit]
	}
	return events, nil
}
