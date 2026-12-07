package backend

import (
	"context"

	"github.com/denisaditya0/go-workflows/workflow"
)

// WorkflowTaskBatchGetter is implemented by backends that can atomically claim
// multiple workflow tasks in one round-trip. It is optional: backends that do not
// implement it keep working through the single-task Backend methods, and workers
// fall back to one task per poll.
type WorkflowTaskBatchGetter interface {
	// GetWorkflowTasks claims up to limit ready workflow tasks, locking them for
	// this worker. It returns an empty slice when no task is ready.
	GetWorkflowTasks(ctx context.Context, queues []workflow.Queue, limit int) ([]*WorkflowTask, error)
}

// ActivityTaskBatchGetter is implemented by backends that can atomically claim
// multiple activity tasks in one round-trip. Optional, like WorkflowTaskBatchGetter.
type ActivityTaskBatchGetter interface {
	// GetActivityTasks claims up to limit ready activity tasks, locking them for
	// this worker. It returns an empty slice when no task is ready.
	GetActivityTasks(ctx context.Context, queues []workflow.Queue, limit int) ([]*ActivityTask, error)
}
