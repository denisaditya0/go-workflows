package backend

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

// TaskClaim is the result of one claim attempt.
//
// Tasks are the claimed work (possibly none). NextDue is the earliest future
// moment at which a claim on the same queues may succeed - a timer or retry
// becoming visible, a lease or sticky window ending. It is the zero time when
// the backend cannot tell or nothing is scheduled.
//
// Returning the hint with the claim keeps one thing in one place: the query that
// decides "claimable now" also decides "claimable at", so the two cannot
// disagree. Workers use it to sleep exactly until then instead of an idle
// rescan (see docs/design-wakeup.md).
type TaskClaim[T any] struct {
	Tasks   []*T
	NextDue time.Time
}

// WorkflowTaskClaimer is implemented by backends that can claim workflow tasks
// and report the next due time in one call.
//
// It is optional so backends and mocks written against Backend keep working;
// workers fall back to GetWorkflowTask/GetWorkflowTasks without a hint.
type WorkflowTaskClaimer interface {
	ClaimWorkflowTasks(ctx context.Context, queues []workflow.Queue, limit int) (TaskClaim[WorkflowTask], error)
}

// WorkflowTaskDueForInstance reports when a workflow task for one execution may
// next become claimable (a future timer or retry, or the instance's lease/sticky
// window ending). It returns the zero time when nothing is scheduled. Workers use
// it to keep that instance's executor cached until the task is due.
type WorkflowTaskDueForInstance interface {
	NextWorkflowTaskDueForInstance(ctx context.Context, instance *core.WorkflowInstance) (time.Time, error)
}

// ActivityTaskClaimer is the activity counterpart of WorkflowTaskClaimer.
type ActivityTaskClaimer interface {
	ClaimActivityTasks(ctx context.Context, queues []workflow.Queue, limit int) (TaskClaim[ActivityTask], error)
}
