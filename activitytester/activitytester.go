package activitytester

import (
	"context"
	"log/slog"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/activityengine"
)

// WithActivityTestState returns a context with an activity state attached that can be used for unit testing
// activities.
func WithActivityTestState(ctx context.Context, activityID, instanceID string, logger *slog.Logger) context.Context {
	if logger == nil {
		logger = slog.Default()
	}

	return activityengine.WithActivityState(ctx, activityengine.NewActivityState(activityID, 0, core.NewWorkflowInstance(instanceID, ""), logger))
}
