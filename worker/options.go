package worker

import (
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
)

type WorkflowWorkerOptions struct {
	// WorkflowsPollers is the number of pollers to start. Defaults to 2.
	WorkflowPollers int

	// MaxParallelWorkflowTasks determines the maximum number of concurrent workflow tasks processed
	// by the worker. 0 (the default) applies DefaultMaxParallelTasks (100); a
	// positive value overrides it; a negative value means no limit (not
	// recommended ÔÇö unbounded concurrency can exhaust memory under load).
	MaxParallelWorkflowTasks int

	// WorkflowHeartbeatInterval is the interval between heartbeat attempts on workflow tasks. Defaults
	// to 25 seconds
	WorkflowHeartbeatInterval time.Duration

	// WorkflowPollingInterval is the interval between polling for new workflow tasks.
	// When backend task notifications are enabled (Postgres LISTEN/NOTIFY), workers
	// can wake immediately instead of waiting for this interval.
	// Defaults to 200ms.
	WorkflowPollingInterval time.Duration

	// WorkflowPollTimeout bounds a single workflow-task poll attempt. Defaults to 30s.
	WorkflowPollTimeout time.Duration

	// MaxWorkflowPollingInterval is the upper bound for adaptive polling backoff on workflow tasks.
	// The polling interval increases on consecutive empty polls and resets to
	// WorkflowPollingInterval when a task is found. Must be >= WorkflowPollingInterval (clamped
	// automatically if lower).
	//
	// 0 (the default) applies DefaultMaxPollingInterval when the backend cannot push
	// task-ready notifications, and the engine's larger notification default (30s) when it
	// can ÔÇö so idle workers stop hammering the database with claim queries. A negative
	// value disables backoff entirely (fixed WorkflowPollingInterval polling).
	//
	// Backoff only governs polls that found nothing. Work that becomes claimable later
	// (a scheduled timer, a retry sleep, an expiring lease) still wakes the worker at its
	// due time through the backend's due-time hint, and a rate-limited queue wakes when
	// its next token refills.
	MaxWorkflowPollingInterval time.Duration

	// WorkflowPollingBackoffMultiplier controls how fast the workflow polling interval grows on
	// empty polls. Defaults to 2.0 if MaxWorkflowPollingInterval is set.
	WorkflowPollingBackoffMultiplier float64

	// WorkflowExecutorCacheSize is the maximum number of cached workflow executors. Defaults to 128.
	WorkflowExecutorCacheSize int

	// WorkflowExecutorCacheTTL is the idle TTL of a cached workflow executor.
	// Defaults to 10 seconds.
	WorkflowExecutorCacheTTL time.Duration

	// WorkflowExecutorCachePinWindow bounds how long an executor for an active
	// workflow may be kept cached until its next task is due (a timer or retry),
	// instead of being evicted by the TTL and replaying its whole history. The
	// cache size still bounds memory. Defaults to 1h; a negative value disables
	// pinning.
	WorkflowExecutorCachePinWindow time.Duration

	// WorkflowExecutorCache is the cache to use for workflow executors. If nil, a default cache implementation
	// will be used.
	WorkflowExecutorCache executor.Cache

	// WorkflowQueues are the queue the worker listens to
	WorkflowQueues []workflow.Queue

	// WorkflowBatchSize is the maximum number of workflow tasks claimed per poll.
	// Batching claims several tasks in one transaction, reducing round-trips under
	// load. Default 1 (one task per poll). Set N > 1 to claim up to N per poll.
	WorkflowBatchSize int
}

type Options struct {
	WorkflowWorkerOptions
	ActivityWorkerOptions

	// Middlewares wraps task execution on both the workflow and activity workers.
	// The first middleware is outermost. Middleware must not affect deterministic
	// workflow execution; see the middleware package documentation.
	Middlewares middleware.Middlewares

	// Hooks observes events as they are appended to a workflow instance's history.
	// Hooks are invoked by the workflow worker after a task is committed, never
	// during replay.
	Hooks middleware.Hooks

	// Scheduler, when set, runs a schedule firing loop alongside the worker. The
	// loop creates workflow instances for due schedules persisted in the backend.
	// Backends that do not implement backend.ScheduleStore cannot run a scheduler.
	Scheduler *ScheduleOptions

	// DrainTimeout bounds how long WaitForCompletion waits for in-flight tasks to
	// finish before canceling them during shutdown. Canceled tasks then get a
	// bounded grace (at most 5s) to unwind; anything still running after that is
	// abandoned and logged, so shutdown always completes. It applies to each
	// worker, so a worker with both workflow and activity task workers may take
	// up to twice this long to drain. 0 (the default) waits indefinitely.
	DrainTimeout time.Duration

	// TaskTimeout bounds how long a single workflow or activity task may run,
	// including the backend calls made while handling it. Without it a stalled
	// backend can hold a pooled connection indefinitely. 0 (the default)
	// disables the bound; callers that need long tasks should set an explicit,
	// generous value rather than leaving it unbounded.
	TaskTimeout time.Duration

	// TaskStuckHandler is called when an in-flight task is marked stuck: it
	// exceeded TaskTimeout, lost its lease (heartbeat extend failed), or was
	// still running when DrainTimeout canceled it. Use it for alerting/metrics.
	// It may be called concurrently from task goroutines.
	//
	// When MaxStuckReplacements > 0 the worker frees the stuck task's slot (up to
	// the cap) so another task can start while the stuck goroutine unwinds;
	// TaskStuckInfo reports whether replacement was granted or the cap was hit.
	TaskStuckHandler func(TaskStuckInfo)

	// MaxStuckReplacements caps how many stuck tasks per engine worker (workflow
	// and activity independently) may each free their slot early to admit
	// replacement work. 0 (the default) grants none. When the cap is reached no
	// more slots are freed and the worker logs that a restart is recommended, so
	// a supervisor can cycle the process.
	MaxStuckReplacements int
}

// ScheduleOptions configures the schedule firing loop the worker runs when
// Options.Scheduler is set. The loop lives in internal/schedulerengine; schedule
// definitions are managed through client.Schedules().
type ScheduleOptions struct {
	// PollInterval is how often the loop looks for due schedules. Defaults to 1s.
	PollInterval time.Duration

	// LeaseDuration is how long a claimed schedule is reserved before another
	// process may retry it. It should comfortably exceed the time needed to create
	// one workflow instance. Defaults to 30s.
	LeaseDuration time.Duration

	// BatchSize is the maximum number of due schedules claimed per poll.
	// Defaults to 50.
	BatchSize int
}

type ActivityWorkerOptions struct {
	// ActivityPollers is the number of pollers to start. Defaults to 2.
	ActivityPollers int

	// MaxParallelActivityTasks determines the maximum number of concurrent activity tasks processed
	// by the worker. 0 (the default) applies DefaultMaxParallelTasks (100); a
	// positive value overrides it; a negative value means no limit (not
	// recommended ÔÇö unbounded concurrency can exhaust memory under load).
	MaxParallelActivityTasks int

	// ActivityHeartbeatInterval is the interval between heartbeat attempts for activity tasks. Defaults
	// to 25 seconds
	ActivityHeartbeatInterval time.Duration

	// ActivityPollingInterval is the interval between polling for new activity tasks.
	// When backend task notifications are enabled (Postgres LISTEN/NOTIFY), workers
	// can wake immediately instead of waiting for this interval.
	// Defaults to 200ms.
	ActivityPollingInterval time.Duration

	// ActivityPollTimeout bounds a single activity-task poll attempt. Defaults to 30s.
	ActivityPollTimeout time.Duration

	// MaxActivityPollingInterval is the upper bound for adaptive polling backoff on activity tasks.
	// The polling interval increases on consecutive empty polls and resets to
	// ActivityPollingInterval when a task is found. Must be >= ActivityPollingInterval (clamped
	// automatically if lower).
	//
	// 0 (the default) applies DefaultMaxPollingInterval when the backend cannot push
	// task-ready notifications, and the engine's larger notification default (30s) when it
	// can ÔÇö so idle workers stop hammering the database with claim queries. A negative
	// value disables backoff entirely (fixed ActivityPollingInterval polling).
	//
	// Backoff only governs polls that found nothing: an activity whose lease expires (a
	// stuck or abandoned attempt) wakes the worker when it becomes reclaimable, and a
	// rate-limited queue wakes when its next token refills.
	MaxActivityPollingInterval time.Duration

	// ActivityPollingBackoffMultiplier controls how fast the activity polling interval grows on
	// empty polls. Defaults to 2.0 if MaxActivityPollingInterval is set.
	ActivityPollingBackoffMultiplier float64

	// ActivityQueues are the queues the worker listens to
	ActivityQueues []workflow.Queue

	// ActivityBatchSize is the maximum number of activity tasks claimed per poll.
	// Batching claims several tasks in one transaction, reducing round-trips under
	// load. Default 1 (one task per poll). Set N > 1 to claim up to N per poll.
	ActivityBatchSize int

	// ActivityRateLimits caps how many activity tasks this worker starts per
	// second, per queue. It exists to protect a downstream dependency: put the
	// activities that call a fragile API on their own queue and rate-limit it,
	// while other queues keep running at full speed.
	//
	// Queues without an entry are unlimited. The gate is applied at claim time —
	// a throttled queue is not polled — so tasks wait in the database instead of
	// occupying a worker slot or an activity lease.
	//
	// The limit is per worker process: with N workers the effective ceiling is
	// N times the configured rate. Size accordingly, or run a single dedicated
	// worker for a strict global cap.
	//
	// Limits can be changed while running with Worker.SetActivityRateLimit /
	// ClearActivityRateLimit.
	ActivityRateLimits map[workflow.Queue]QueueRateLimit
}

// QueueRateLimit is the per-queue activity rate limit. It is an alias of
// client.QueueRateLimit so the dashboard and control-plane callers do not have
// to import the worker package for the type.
type QueueRateLimit = client.QueueRateLimit

// StuckReason describes why a task was marked stuck.
type StuckReason string

const (
	// StuckReasonTimeout means the task exceeded TaskTimeout.
	StuckReasonTimeout StuckReason = "timeout"
	// StuckReasonLeaseLost means a heartbeat extend failed and the task was canceled.
	StuckReasonLeaseLost StuckReason = "lease lost"
	// StuckReasonDrainTimeout means the task was still running when DrainTimeout canceled it.
	StuckReasonDrainTimeout StuckReason = "drain timeout"
)

// TaskStuckInfo describes a task marked stuck by a worker.
type TaskStuckInfo struct {
	// Kind is "workflow", "activity", or "task".
	Kind string
	// InstanceID and ExecutionID identify the workflow instance being handled.
	InstanceID  string
	ExecutionID string
	// TaskID is the workflow task ID or activity ID.
	TaskID string
	// Queue is the queue the task belonged to.
	Queue workflow.Queue
	// Reason says why the task was marked stuck.
	Reason StuckReason
	// Duration is how long the task had been running when it was marked stuck.
	Duration time.Duration
	// ReplacementGranted is true when the stuck task's slot was freed early so
	// another task could start.
	ReplacementGranted bool
	// MaxReplacementsReached is true when MaxStuckReplacements prevented freeing a slot.
	MaxReplacementsReached bool
}

// DefaultMaxParallelTasks is applied when MaxParallelWorkflowTasks or
// MaxParallelActivityTasks is 0 (the default). It bounds concurrent task
// execution so a busy queue cannot exhaust worker memory; set a negative
// value to opt out.
const DefaultMaxParallelTasks = 100

// DefaultMaxPollingInterval is the adaptive-backoff upper bound applied when
// MaxWorkflowPollingInterval / MaxActivityPollingInterval is 0 (the default)
// and the backend cannot push task-ready notifications (i.e. polling is the
// only way to discover work). Idle workers then back off from the base
// polling interval (200ms) to this bound instead of claiming at the base rate
// forever ÔÇö without it every idle worker issues ~4 claim transactions per
// second, scaling linearly with worker count. The interval resets to the base
// rate as soon as a poll finds work.
//
// With backend.WithTaskNotifications the engine applies a much larger default
// (30s) instead, because NOTIFY wakes pollers immediately regardless of the
// polling interval. Backoff governs only polls that found nothing: future work
// (a timer, a retry sleep, an expiring lease) wakes the poller at that work's
// due time, so the cap bounds how stale an *unpredictable* wake-up may be. Set a
// negative value to disable backoff entirely.
const DefaultMaxPollingInterval = 2 * time.Second

// resolveMaxParallel maps the public option semantics (0 = default, negative =
// unlimited) onto the engine's (0 = unlimited, positive = limit).
func resolveMaxParallel(v int) int {
	switch {
	case v == 0:
		return DefaultMaxParallelTasks
	case v < 0:
		return 0 // engine: no limit
	default:
		return v
	}
}

// notificationsEnabled reports whether the backend can push task-ready
// notifications. It never calls TaskReady (which would register a subscriber):
// backends that can answer cheaply implement backend.TaskNotificationStatus, and
// the rest are assumed to notify because the engine will register a channel.
func notificationsEnabled(b backend.Backend) bool {
	if s, ok := b.(backend.TaskNotificationStatus); ok {
		return s.TaskNotificationsEnabled()
	}

	_, ok := b.(backend.TaskNotifier)

	return ok
}

// resolveMaxPollingInterval maps the public polling-backoff semantics onto the
// engine's. An explicit value (positive cap or negative opt-out) passes through
// unchanged. The default (0) resolves to DefaultMaxPollingInterval when the
// backend cannot push task-ready notifications, or stays 0 when it can, so the
// engine applies its larger notification-aware default (30s).
func resolveMaxPollingInterval(v time.Duration, notifications bool) time.Duration {
	if v != 0 {
		return v
	}
	if notifications {
		return 0 // engine: notification default (30s)
	}
	return DefaultMaxPollingInterval
}

var DefaultOptions = Options{
	WorkflowWorkerOptions: WorkflowWorkerOptions{
		WorkflowPollers:           2,
		WorkflowPollingInterval:   200 * time.Millisecond,
		WorkflowPollTimeout:       30 * time.Second,
		MaxParallelWorkflowTasks:  0, // 0 = DefaultMaxParallelTasks (100)
		WorkflowHeartbeatInterval: 25 * time.Second,
		WorkflowBatchSize:         1,

		WorkflowExecutorCacheSize:      128,
		WorkflowExecutorCacheTTL:       time.Second * 10,
		WorkflowExecutorCachePinWindow: time.Hour,
		WorkflowExecutorCache:          nil,
	},

	ActivityWorkerOptions: ActivityWorkerOptions{
		ActivityPollers:           2,
		ActivityPollingInterval:   200 * time.Millisecond,
		ActivityPollTimeout:       30 * time.Second,
		MaxParallelActivityTasks:  0, // 0 = DefaultMaxParallelTasks (100)
		ActivityHeartbeatInterval: 25 * time.Second,
		ActivityBatchSize:         1,
	},
}

// WithScheduler returns a copy of DefaultOptions with a built-in scheduler enabled.
// Use it with worker.New to run the scheduler alongside the workflow and activity
// workers without losing the defaults for the other worker options.
func WithScheduler(options *ScheduleOptions) *Options {
	opts := DefaultOptions
	opts.Scheduler = options
	return &opts
}
