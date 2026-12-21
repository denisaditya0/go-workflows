package history

// WorkflowExecutionTerminatedAttributes is attached to a
// WorkflowExecutionTerminated event. Termination is a forced stop: the workflow is
// not run again and its queued work is discarded.
type WorkflowExecutionTerminatedAttributes struct {
	Reason string `json:"reason,omitempty"`
}
