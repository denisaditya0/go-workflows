// Package keys is the public catalogue of metric names emitted by go-workflows.
//
// It is the contract between the engine and a metrics client implementation: a
// name's kind (counter/gauge/timing/distribution), unit and allowed tags are part
// of the API. Emit with the constants, not string literals, so a rename is a
// compile error. Cardinality rule: tags are only emitted from declared, bounded
// values (queue, event type, developer-registered activity name, fixed reason);
// never instance/execution IDs or user-supplied metadata.
package keys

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

	// Worker task lifecycle faults. All carry the "kind" tag (workflow/activity).
	TaskPollError = Prefix + "worker.task.poll_error"
	TaskLeaseLost = Prefix + "worker.task.lease_lost"
	TaskStuck     = Prefix + "worker.task.stuck"

	WorkflowInstanceCacheSize     = Prefix + "workflow.cache.size"
	WorkflowInstanceCacheEviction = Prefix + "workflow.cache.eviction"

	// Activities
	ActivityTaskScheduled = Prefix + "activity.task.scheduled"
	ActivityTaskProcessed = Prefix + "activity.task.processed"
	ActivityTaskDelay     = Prefix + "activity.task.time_in_queue"
	ActivityTaskFailed    = Prefix + "activity.task.failed"

	// ActivityTaskAbandoned counts attempts whose deadline/cancellation returned
	// while the activity goroutine was still running. Go cannot stop it, so the
	// attempt may keep running (and producing side effects) until it returns.
	ActivityTaskAbandoned = Prefix + "activity.task.abandoned"

	// Task notification listener (LISTEN/NOTIFY)
	NotifyListenerConnected  = Prefix + "notify.listener.connected"
	NotifyListenerReconnects = Prefix + "notify.listener.reconnects"

	// Batch claiming (worker poll): distribution of tasks per claim.
	WorkflowTaskBatchSize     = Prefix + "workflow.task.batch_size"
	ActivityTaskBatchSize     = Prefix + "activity.task.batch_size"
	WorkflowTaskClaimDuration = Prefix + "workflow.task.claim_duration"
	ActivityTaskClaimDuration = Prefix + "activity.task.claim_duration"

	// Scheduler
	SchedulerTickClaimed   = Prefix + "scheduler.tick.claimed"
	SchedulerClaimDuration = Prefix + "scheduler.claim_duration"
	SchedulerFired         = Prefix + "scheduler.fire"
	SchedulerSkipped       = Prefix + "scheduler.skip"
	SchedulerErrors        = Prefix + "scheduler.error"
)

// Tag names. Only these labels may appear on an emitted metric.
const (
	// Backend being used
	Backend = "backend"

	// Reason for evicting an entry from the workflow instance cache
	EvictionReason = "reason"

	SubWorkflow    = "subworkflow"
	ContinuedAsNew = "continued_as_new"

	ActivityName = "activity"
	EventName    = "event"

	// Kind is "workflow" or "activity" for worker task metrics.
	Kind = "kind"

	// SchedulerReason is the reason a scheduler tick was skipped (e.g. overlap).
	SchedulerReason = "reason"

	// StuckReason is the stuck-task reason (timeout, lease lost, drain timeout).
	StuckReason = "reason"
)

// MetricKind is the metric family a key belongs to.
type MetricKind string

const (
	KindCounter      MetricKind = "counter"
	KindGauge        MetricKind = "gauge"
	KindTiming       MetricKind = "timing"
	KindDistribution MetricKind = "distribution"
)

// Spec declares one metric: its emission kind, unit, tag names and meaning.
type Spec struct {
	Name        string
	Kind        MetricKind
	Unit        string
	Tags        []string
	Description string
}

// Catalog is the declared contract for every emitted key. docs/metrics.md mirrors
// it; a new key must be added here.
var Catalog = []Spec{
	{WorkflowInstanceCreated, KindCounter, "instances", nil, "Workflow instances created through a client."},
	{WorkflowInstanceFinished, KindCounter, "instances", []string{SubWorkflow, ContinuedAsNew}, "Workflow executions that reached a terminal state."},
	{WorkflowTaskProcessed, KindTiming, "seconds", []string{EventName}, "Time spent executing a workflow task."},
	{WorkflowTaskDelay, KindTiming, "seconds", []string{EventName}, "Time a workflow task waited between becoming runnable and being claimed."},
	{WorkflowTaskFailed, KindCounter, "tasks", nil, "Workflow task executions that returned an error."},
	{TaskPanic, KindCounter, "tasks", nil, "Tasks whose processing panicked and were recovered."},
	{TaskPollError, KindCounter, "errors", []string{Kind}, "Polls that failed without returning work."},
	{TaskLeaseLost, KindCounter, "tasks", []string{Kind}, "Heartbeat lease extensions that failed; the task is canceled for retry."},
	{TaskStuck, KindCounter, "tasks", []string{Kind, StuckReason}, "Tasks marked stuck (timeout, lease loss, drain timeout)."},
	{WorkflowInstanceCacheSize, KindGauge, "entries", nil, "Current workflow executor cache size."},
	{WorkflowInstanceCacheEviction, KindCounter, "entries", []string{EvictionReason}, "Workflow executor cache entries evicted."},
	{ActivityTaskScheduled, KindCounter, "tasks", nil, "Activity tasks scheduled by completed workflow tasks."},
	{ActivityTaskProcessed, KindTiming, "seconds", []string{ActivityName}, "Time spent executing an activity attempt."},
	{ActivityTaskDelay, KindTiming, "seconds", []string{ActivityName}, "Time an activity task waited between scheduling and being claimed."},
	{ActivityTaskFailed, KindCounter, "attempts", []string{ActivityName}, "Activity attempts that returned an error (including retryable)."},
	{ActivityTaskAbandoned, KindCounter, "attempts", []string{ActivityName}, "Activity attempts abandoned while their goroutine was still running."},
	{NotifyListenerConnected, KindGauge, "boolean", nil, "1 while the task-notification listener holds a connection, else 0."},
	{NotifyListenerReconnects, KindCounter, "reconnects", nil, "Notification listener reconnection attempts."},
	{WorkflowTaskBatchSize, KindDistribution, "tasks", nil, "Workflow tasks claimed per poll."},
	{ActivityTaskBatchSize, KindDistribution, "tasks", nil, "Activity tasks claimed per poll."},
	{WorkflowTaskClaimDuration, KindTiming, "seconds", nil, "Time spent in one workflow task claim round-trip."},
	{ActivityTaskClaimDuration, KindTiming, "seconds", nil, "Time spent in one activity task claim round-trip."},
	{SchedulerTickClaimed, KindCounter, "schedules", nil, "Due schedules claimed per scheduler tick."},
	{SchedulerClaimDuration, KindTiming, "seconds", nil, "Time spent claiming due schedules."},
	{SchedulerFired, KindCounter, "fires", nil, "Schedule fires that created (or found existing) their instance."},
	{SchedulerSkipped, KindCounter, "fires", []string{SchedulerReason}, "Schedule fires skipped (overlap or ended)."},
	{SchedulerErrors, KindCounter, "errors", nil, "Schedule fires that failed to start their instance."},
}
