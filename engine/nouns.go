package engine

import "github.com/denisaditya0/go-workflows/v2/engine/core"

// The shared nouns live in engine/core so the history, payload, and converter
// subpackages can use them without importing this package (which imports those
// subpackages). They are re-exported here so callers can name everything a
// Backend signature needs through engine alone.
type (
	Queue                 = core.Queue
	WorkflowInstance      = core.WorkflowInstance
	WorkflowMetadata      = core.WorkflowMetadata
	WorkflowInstanceState = core.WorkflowInstanceState
)

const (
	QueueDefault = core.QueueDefault
	QueueSystem  = core.QueueSystem

	MaxInstanceIDLength   = core.MaxInstanceIDLength
	MaxWorkflowNameLength = core.MaxWorkflowNameLength
	MaxExecutionIDLength  = core.MaxExecutionIDLength
	MaxScheduleIDLength   = core.MaxScheduleIDLength
	MaxSignalNameLength   = core.MaxSignalNameLength

	WorkflowInstanceStateActive         = core.WorkflowInstanceStateActive
	WorkflowInstanceStateContinuedAsNew = core.WorkflowInstanceStateContinuedAsNew
	WorkflowInstanceStateFinished       = core.WorkflowInstanceStateFinished
)

var (
	ErrInstanceIDTooLong   = core.ErrInstanceIDTooLong
	ErrWorkflowNameTooLong = core.ErrWorkflowNameTooLong
	ErrSignalNameTooLong   = core.ErrSignalNameTooLong
)

// NewWorkflowInstance returns a new root workflow instance.
func NewWorkflowInstance(instanceID, executionID string) *WorkflowInstance {
	return core.NewWorkflowInstance(instanceID, executionID)
}

// NewSubWorkflowInstance returns a sub-workflow instance linked to its parent.
func NewSubWorkflowInstance(instanceID, executionID string, parentInstance *WorkflowInstance, parentEventID int64) *WorkflowInstance {
	return core.NewSubWorkflowInstance(instanceID, executionID, parentInstance, parentEventID)
}

// ValidateInstanceID reports whether an instance ID is within the size limit.
func ValidateInstanceID(instanceID string) error { return core.ValidateInstanceID(instanceID) }

// ValidateWorkflowName reports whether a workflow name is within the size limit.
func ValidateWorkflowName(name string) error { return core.ValidateWorkflowName(name) }

// ValidateSignalName reports whether a signal name is within the size limit.
func ValidateSignalName(name string) error { return core.ValidateSignalName(name) }

// ValidQueue reports whether q is a valid queue name.
func ValidQueue(q Queue) error { return core.ValidQueue(q) }
