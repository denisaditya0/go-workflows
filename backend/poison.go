package backend

import "context"

// WorkflowTaskFailureRecorder is implemented by backends that can track consecutive
// workflow-task execution failures and decide when a workflow should be quarantined.
//
// The worker calls it on the error path of task execution: it records the failure
// and, once the configured MaxWorkflowTaskAttempts is reached, the worker completes
// the instance as failed so it stops being scheduled. Failures that the executor
// turns into a normal workflow failure (panics, history-size overruns, replay
// mismatches) never reach this path — those already fail the workflow.
//
// This is an optional capability rather than a method on Backend so existing
// backends and mocks keep compiling; callers must type-assert for it.
type WorkflowTaskFailureRecorder interface {
	// RecordWorkflowTaskFailure increments the instance's consecutive task-failure
	// count and reports whether it has reached MaxWorkflowTaskAttempts. It is a
	// no-op (returns false) when MaxWorkflowTaskAttempts is <= 0 or the instance is
	// no longer active.
	RecordWorkflowTaskFailure(ctx context.Context, task *WorkflowTask) (quarantined bool, err error)
}
