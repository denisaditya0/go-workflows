package metrickeys

const (
	Prefix = "workflows."

	// Workflows
	WorkflowInstanceCreated  = Prefix + "workflow.created"
	WorkflowInstanceFinished = Prefix + "workflow.finished"

	WorkflowTaskProcessed = Prefix + "workflow.task.processed"
	WorkflowTaskDelay     = Prefix + "workflow.task.time_in_queue"
	WorkflowTaskFailed    = Prefix + "workflow.task.failed"

	// TaskPanic counts tasks whose processing panicked. The panic is recovered
	// (the worker stays alive) and the task is left for the lease/retry path.
	TaskPanic = Prefix + "worker.task.panic"

	WorkflowInstanceCacheSize     = Prefix + "workflow.cache.size"
	WorkflowInstanceCacheEviction = Prefix + "workflow.cache.eviction"

	// Activities
	ActivityTaskScheduled = Prefix + "activity.task.scheduled"
	ActivityTaskProcessed = Prefix + "activity.task.processed"
	ActivityTaskDelay     = Prefix + "activity.task.time_in_queue"

	// ActivityTaskAbandoned counts attempts whose deadline/cancellation returned
	// while the activity goroutine was still running. Go cannot stop it, so the
	// attempt may keep running (and producing side effects) until it returns.
	ActivityTaskAbandoned = Prefix + "activity.task.abandoned"

	// Task notification listener (LISTEN/NOTIFY)
	NotifyListenerConnected  = Prefix + "notify.listener.connected"
	NotifyListenerReconnects = Prefix + "notify.listener.reconnects"

	// Batch claiming (worker poll)
	WorkflowTaskBatchClaimed  = Prefix + "workflow.task.batch_claimed"
	ActivityTaskBatchClaimed  = Prefix + "activity.task.batch_claimed"
	WorkflowTaskClaimDuration = Prefix + "workflow.task.claim_duration"
	ActivityTaskClaimDuration = Prefix + "activity.task.claim_duration"

	// Scheduler
	SchedulerTickClaimed   = Prefix + "scheduler.tick.claimed"
	SchedulerClaimDuration = Prefix + "scheduler.claim_duration"
	SchedulerFired         = Prefix + "scheduler.fire"
	SchedulerSkipped       = Prefix + "scheduler.skip"
	SchedulerErrors        = Prefix + "scheduler.error"
)

// Tag names
const (
	// Backend being used
	Backend = "backend"

	// Reason for evicting an entry from the workflow instance cache
	EvictionReason = "reason"

	SubWorkflow    = "subworkflow"
	ContinuedAsNew = "continued_as_new"

	ActivityName = "activity"
	EventName    = "event"

	// SchedulerReason is the reason a scheduler tick was skipped (e.g. overlap).
	SchedulerReason = "reason"
)
