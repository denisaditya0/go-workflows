package diag

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

// HistoryPage returns at most limit events for an instance, using the backend's
// paged query when available. limit <= 0 means no limit.
func HistoryPage(ctx context.Context, b Backend, instance *core.WorkflowInstance, afterSequenceID *int64, limit int) ([]*history.Event, error) {
	if pager, ok := b.(engine.HistoryPager); ok {
		return pager.GetWorkflowInstanceHistoryPage(ctx, instance, afterSequenceID, limit)
	}

	events, err := b.GetWorkflowInstanceHistory(ctx, instance, nil)
	if err != nil {
		return nil, err
	}
	if afterSequenceID != nil {
		filtered := make([]*history.Event, 0, len(events))
		for _, event := range events {
			if event.SequenceID > *afterSequenceID {
				filtered = append(filtered, event)
			}
		}
		events = filtered
	}
	if limit > 0 && len(events) > limit {
		events = events[:limit]
	}
	return events, nil
}
