package core

import (
	"errors"
	"fmt"
)

// MaxInstanceIDLength is the maximum allowed length of a workflow InstanceID. It
// matches the instance_id column width in the Postgres schema (varchar(256)).
const MaxInstanceIDLength = 256

// Storage-backed identifier limits. These mirror the Postgres column widths and
// are the single source of truth for validation, so Go and the schema cannot
// drift.
const (
	// MaxWorkflowNameLength matches the instances.workflow_name column width.
	MaxWorkflowNameLength = 128
	// MaxExecutionIDLength matches the execution_id column width.
	MaxExecutionIDLength = 128
	// MaxScheduleIDLength matches the schedules.id column width.
	MaxScheduleIDLength = 200
)

// ErrInstanceIDTooLong is returned when a provided InstanceID exceeds MaxInstanceIDLength.
var ErrInstanceIDTooLong = errors.New("instance ID too long")

// ErrWorkflowNameTooLong is returned when a workflow name exceeds MaxWorkflowNameLength.
var ErrWorkflowNameTooLong = errors.New("workflow name too long")

// MaxSignalNameLength bounds signal names. A name is stored with every signal
// event, so an unbounded one is a cheap memory/row-size amplifier.
const MaxSignalNameLength = 128

// ErrSignalNameTooLong is returned when a signal name exceeds MaxSignalNameLength.
var ErrSignalNameTooLong = errors.New("signal name too long")

// ValidateSignalName checks that a signal name is non-empty and bounded.
func ValidateSignalName(name string) error {
	if name == "" {
		return errors.New("signal name must not be empty")
	}
	if len(name) > MaxSignalNameLength {
		return fmt.Errorf("%w: %d > %d", ErrSignalNameTooLong, len(name), MaxSignalNameLength)
	}
	return nil
}

// ValidateWorkflowName checks that a workflow name is non-empty and within the
// storage length bound.
func ValidateWorkflowName(name string) error {
	if name == "" {
		return errors.New("workflow name must not be empty")
	}
	if len(name) > MaxWorkflowNameLength {
		return fmt.Errorf("%w: %d > %d", ErrWorkflowNameTooLong, len(name), MaxWorkflowNameLength)
	}
	return nil
}

// ValidateInstanceID checks that an InstanceID is non-empty and within the storage
// length bound. It returns a clear error instead of letting an oversize value fail
// later at the database.
func ValidateInstanceID(instanceID string) error {
	if instanceID == "" {
		return errors.New("instance ID must not be empty")
	}
	if len(instanceID) > MaxInstanceIDLength {
		return fmt.Errorf("%w: %d > %d", ErrInstanceIDTooLong, len(instanceID), MaxInstanceIDLength)
	}
	return nil
}

type WorkflowInstance struct {
	// InstanceID is the ID of the workflow instance.
	InstanceID string `json:"instance_id,omitempty"`

	// ExecutionID is the ID of the current execution of the workflow instance.
	ExecutionID string `json:"execution_id,omitempty"`

	// Parent refers to the parent workflow instance if this instance is a sub-workflow.
	Parent *WorkflowInstance `json:"parent,omitempty"`

	// ParentEventID is the ID of the event in the parent workflow that started this sub-workflow.
	ParentEventID int64 `json:"parent_event_id,omitempty"`
}

func NewWorkflowInstance(instanceID, executionID string) *WorkflowInstance {
	return &WorkflowInstance{
		InstanceID:  instanceID,
		ExecutionID: executionID,
	}
}

func NewSubWorkflowInstance(instanceID, executionID string, parentInstance *WorkflowInstance, parentEventID int64) *WorkflowInstance {
	return &WorkflowInstance{
		InstanceID:    instanceID,
		ExecutionID:   executionID,
		Parent:        parentInstance,
		ParentEventID: parentEventID,
	}
}

func (wi *WorkflowInstance) SubWorkflow() bool {
	return wi.Parent != nil
}
