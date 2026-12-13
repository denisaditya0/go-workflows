package backend

import (
	"time"

	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

// WorkflowTask represents work for one workflow execution slice.
type WorkflowTask struct {
	// ID is an identifier for this task. It's set by the backend
	ID string

	// Queue is the queue of the workflow instance
	Queue workflow.Queue

	// WorkflowInstance is the workflow instance that this task is for
	WorkflowInstance *core.WorkflowInstance

	// WorkflowInstanceState is the state of the workflow instance when the task was dequeued
	WorkflowInstanceState core.WorkflowInstanceState

	// Metadata is the metadata of the workflow instance
	Metadata *metadata.WorkflowMetadata

	// LastSequenceID is the sequence ID of the newest event in the workflow instances's history
	LastSequenceID int64

	// Quarantined is a transient hint set by the worker when it is completing this
	// task because the instance is being quarantined after repeated task-execution
	// failures. Backends that support quarantining persist it on completion so the
	// instance can be distinguished from an ordinary failure. It is not read back
	// from the database into the task.
	Quarantined bool

	// NewEvents are new events since the last task execution
	NewEvents []*history.Event

	// Backend specific data, only the producer of the task should rely on this.
	CustomData any
}

// ActivityTask represents one activity execution.
type ActivityTask struct {
	ID string

	// ActivityID is the ID of the activity event
	ActivityID string

	Queue workflow.Queue

	WorkflowInstance *core.WorkflowInstance

	Event *history.Event

	// ScheduledAt is when the activity became available to be claimed, as measured
	// by whoever dispatched the task. Backends set it from the activity row's
	// timestamp; the tester sets it from its wall clock. It is used to enforce
	// ActivityOptions.ScheduleToStartTimeout. Zero means "unknown", in which case
	// the event timestamp is used as a fallback.
	ScheduledAt time.Time
}
