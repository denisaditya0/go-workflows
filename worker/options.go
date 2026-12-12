package worker

import (
	"time"

	"github.com/denisaditya0/go-workflows/middleware"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/denisaditya0/go-workflows/workflow/executor"
)

type WorkflowWorkerOptions struct {
	// WorkflowsPollers is the number of pollers to start. Defaults to 2.
	WorkflowPollers int

	// MaxParallelWorkflowTasks determines the maximum number of concurrent workflow tasks processed
	// by the worker. 0 (the default) applies DefaultMaxParallelTasks (100); a
	// positive value overrides it; a negative value means no limit (not
	// recommended — unbounded concurrency can exhaust memory under load).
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
	// When set (> 0), the polling interval increases on consecutive empty polls and resets to
	// WorkflowPollingInterval when a task is found. Must be >= WorkflowPollingInterval (clamped
	// automatically if lower). 0 means no backoff (default behavior).
	MaxWorkflowPollingInterval time.Duration

	// WorkflowPollingBackoffMultiplier controls how fast the workflow polling interval grows on
	// empty polls. Defaults to 2.0 if MaxWorkflowPollingInterval is set.
	WorkflowPollingBackoffMultiplier float64

	// WorkflowExecutorCache is the max size of the workflow executor cache. Defaults to 128
	WorkflowExecutorCacheSize int

	// WorkflowExecutorCache is the max TTL of the workflow executor cache. Defaults to 10 seconds
	WorkflowExecutorCacheTTL time.Duration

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

	// Scheduler, when set, runs a scheduler polling loop alongside the worker. The
	// loop creates workflow instances for due schedules persisted in the backend.
	// Backends that do not implement backend.ScheduleStore cannot run a scheduler.
	Scheduler *scheduler.Options

	// DrainTimeout bounds how long WaitForCompletion waits for in-flight tasks to
	// finish before canceling them during shutdown. It applies to each worker, so a
	// worker with both workflow and activity task workers may take up to twice this
	// long to drain. 0 (the default) waits indefinitely.
	DrainTimeout time.Duration

	// SingleWorkerMode enables optimizations for scenarios where only a single worker
	// is processing tasks. This should only be enabled when you have exactly one worker
	// instance running.
	SingleWorkerMode bool
}

type ActivityWorkerOptions struct {
	// ActivityPollers is the number of pollers to start. Defaults to 2.
	ActivityPollers int

	// MaxParallelActivityTasks determines the maximum number of concurrent activity tasks processed
	// by the worker. 0 (the default) applies DefaultMaxParallelTasks (100); a
	// positive value overrides it; a negative value means no limit (not
	// recommended — unbounded concurrency can exhaust memory under load).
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
	// When set (> 0), the polling interval increases on consecutive empty polls and resets to
	// ActivityPollingInterval when a task is found. Must be >= ActivityPollingInterval (clamped
	// automatically if lower). 0 means no backoff (default behavior).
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
}

// DefaultMaxParallelTasks is applied when MaxParallelWorkflowTasks or
// MaxParallelActivityTasks is 0 (the default). It bounds concurrent task
// execution so a busy queue cannot exhaust worker memory; set a negative
// value to opt out.
const DefaultMaxParallelTasks = 100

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

var DefaultOptions = Options{
	WorkflowWorkerOptions: WorkflowWorkerOptions{
		WorkflowPollers:           2,
		WorkflowPollingInterval:   200 * time.Millisecond,
		WorkflowPollTimeout:       30 * time.Second,
		MaxParallelWorkflowTasks:  0, // 0 = DefaultMaxParallelTasks (100)
		WorkflowHeartbeatInterval: 25 * time.Second,
		WorkflowBatchSize:         1,

		WorkflowExecutorCacheSize: 128,
		WorkflowExecutorCacheTTL:  time.Second * 10,
		WorkflowExecutorCache:     nil,
	},

	ActivityWorkerOptions: ActivityWorkerOptions{
		ActivityPollers:           2,
		ActivityPollingInterval:   200 * time.Millisecond,
		ActivityPollTimeout:       30 * time.Second,
		MaxParallelActivityTasks:  0, // 0 = DefaultMaxParallelTasks (100)
		ActivityHeartbeatInterval: 25 * time.Second,
		ActivityBatchSize:         1,
	},

	// By default, SingleWorkerMode is disabled
	SingleWorkerMode: false,
}

// WithScheduler returns a copy of DefaultOptions with a built-in scheduler enabled.
// Use it with worker.New to run the scheduler alongside the workflow and activity
// workers without losing the defaults for the other worker options.
func WithScheduler(options *scheduler.Options) *Options {
	opts := DefaultOptions
	opts.Scheduler = options
	return &opts
}
