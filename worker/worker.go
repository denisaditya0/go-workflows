// Package worker is the execution plane. It polls the backend's workflow and
// activity queues and runs the registered code: workflow tasks are handed to
// workflow/executor, activity tasks to internal/activityengine. The worker calls
// down into the backend and executor; nothing calls back up into it. See
// docs/architecture.md (Flow B). The poll/dispatch loop lives in
// internal/workerengine.
package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/backend"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/schedulerengine"
	"github.com/denisaditya0/go-workflows/v2/internal/signals"
	internal "github.com/denisaditya0/go-workflows/v2/internal/workerengine"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

type Worker struct {
	backend backend.Backend

	registry *registry.Registry

	workers []worker

	hooks middleware.Hooks

	// queueGate is shared with the engine workers so pause/resume applies to
	// both workflow and activity polling.
	queueGate *internal.QueueGate

	// activityRateLimiters are the engine workers that support runtime rate
	// limit changes (the activity worker).
	activityRateLimiters []activityRateLimiter

	// queues are the queues this worker polls (workflow + activity, plus the
	// engine's defaults). Runtime queue control rejects anything else so a
	// typo or an arbitrary name cannot grow the pause/rate-limit maps.
	queues []workflow.Queue

	// runCancel cancels the context handed to the engine workers. It is used to
	// stop already-started workers when a later worker fails to start.
	runCancel context.CancelFunc
}

type worker interface {
	Start(context.Context) error
	WaitForCompletion() error
}

type activityRateLimiter interface {
	SetRateLimit(queue core.Queue, limit internal.RateLimit) bool
	GetRateLimit(queue core.Queue) (internal.RateLimit, bool)
}

// New creates a worker that processes workflows and activities.
func New(backend backend.Backend, options *Options) *Worker {
	registry := registry.New()

	if options == nil {
		options = &DefaultOptions
	}

	gate := internal.NewQueueGate()
	stuckHandler := adaptStuckHandler(options.TaskStuckHandler)
	workflowWorker, activityWorker := newEngineWorkers(backend, registry, options, gate, stuckHandler)

	workers := []worker{workflowWorker, activityWorker}

	if options.Scheduler != nil {
		// Scheduled launches go through the worker's own client so they inherit
		// the same middleware and configuration as other creates.
		scheduleClient := client.New(backend, client.WithMiddleware(options.Middlewares...))
		engine, err := schedulerengine.New(backend, scheduledInstanceStarter(scheduleClient), schedulerEngineOptions(options.Scheduler))
		if err != nil {
			panic(fmt.Errorf("starting built-in scheduler: %w", err))
		}
		workers = append(workers, engine)
	}

	if backend.Options().RetentionPeriod > 0 {
		workers = append(workers, internal.NewRetentionWorker(backend))
	}

	// Register internal activities
	w := newWorker(backend, registry, workers)
	w.queueGate = gate
	w.queues = workerQueueSet(append(append([]workflow.Queue(nil), options.WorkflowQueues...), options.ActivityQueues...)...)
	if c, ok := activityWorker.(activityRateLimiter); ok {
		w.activityRateLimiters = append(w.activityRateLimiters, c)
	}
	w.hooks = options.Hooks
	return w
}

// newEngineWorkers builds the workflow and activity engine workers from the
// shared options. Both full workers and the orchestrator use it so option
// mapping (middleware, hooks, timeouts, admission) has one implementation.
func newEngineWorkers(
	backend backend.Backend,
	registry *registry.Registry,
	options *Options,
	gate *internal.QueueGate,
	stuckHandler func(internal.StuckTask),
) (worker, worker) {
	workflowWorker := newWorkflowWorker(backend, registry, &options.WorkflowWorkerOptions, options.Middlewares, options.Hooks, options.DrainTimeout, options.TaskTimeout, gate, stuckHandler, options.MaxStuckReplacements)
	activityWorker := newActivityWorker(backend, registry, &options.ActivityWorkerOptions, options.Middlewares, options.DrainTimeout, options.TaskTimeout, gate, stuckHandler, options.MaxStuckReplacements)

	return workflowWorker, activityWorker
}

// NewWorkflowWorker creates a worker that only processes workflows.
func NewWorkflowWorker(backend backend.Backend, options *WorkflowWorkerOptions) *Worker {
	registry := registry.New()
	gate := internal.NewQueueGate()

	w := newWorker(backend, registry, []worker{newWorkflowWorker(backend, registry, options, nil, nil, 0, 0, gate, nil, 0)})
	w.queueGate = gate
	w.queues = workerQueueSet(options.WorkflowQueues...)
	return w
}

// NewActivityWorker creates a worker that only processes activities.
func NewActivityWorker(backend backend.Backend, options *ActivityWorkerOptions) *Worker {
	registry := registry.New()
	gate := internal.NewQueueGate()
	aw := newActivityWorker(backend, registry, options, nil, 0, 0, gate, nil, 0)

	w := newWorker(backend, registry, []worker{aw})
	w.queueGate = gate
	w.queues = workerQueueSet(options.ActivityQueues...)
	if c, ok := aw.(activityRateLimiter); ok {
		w.activityRateLimiters = append(w.activityRateLimiters, c)
	}
	return w
}

func newWorker(backend backend.Backend, registry *registry.Registry, workers []worker) *Worker {
	// Register system activites and workflows
	if err := registry.RegisterActivity(&signals.Activities{Signaler: client.New(backend)}); err != nil {
		panic(fmt.Errorf("registering internal activities: %w", err))
	}

	return &Worker{
		backend: backend,

		workers:   workers,
		registry:  registry,
		queueGate: internal.NewQueueGate(),
	}
}

func newActivityWorker(backend backend.Backend, registry *registry.Registry, options *ActivityWorkerOptions, mws middleware.Middlewares, drainTimeout, taskTimeout time.Duration, gate *internal.QueueGate, stuckHandler func(internal.StuckTask), maxStuckReplacements int) worker {
	if options == nil {
		options = &DefaultOptions.ActivityWorkerOptions
	}

	validateQueues(options.ActivityQueues)

	activityBatchSize := options.ActivityBatchSize
	if activityBatchSize == 0 {
		activityBatchSize = 1
	}

	activityWorker := internal.NewActivityWorker(backend, registry, clock.New(), internal.WorkerOptions{
		Pollers:              options.ActivityPollers,
		PollingInterval:      options.ActivityPollingInterval,
		MaxPollingInterval:   resolveMaxPollingInterval(options.MaxActivityPollingInterval, notificationsEnabled(backend)),
		BackoffMultiplier:    options.ActivityPollingBackoffMultiplier,
		MaxParallelTasks:     resolveMaxParallel(options.MaxParallelActivityTasks),
		BatchSize:            activityBatchSize,
		BatchMetric:          metrickeys.ActivityTaskBatchSize,
		Kind:                 "activity",
		ClaimDurationMetric:  metrickeys.ActivityTaskClaimDuration,
		HeartbeatInterval:    options.ActivityHeartbeatInterval,
		PollTimeout:          options.ActivityPollTimeout,
		DrainTimeout:         drainTimeout,
		TaskTimeout:          taskTimeout,
		Middlewares:          mws,
		Queues:               options.ActivityQueues,
		QueueGate:            gate,
		RateLimits:           toRateLimits(options.ActivityRateLimits),
		TaskStuckHandler:     stuckHandler,
		MaxStuckReplacements: maxStuckReplacements,
	})

	return activityWorker
}

// scheduledInstanceStarter creates the workflow instance for one due schedule
// through the worker's client.
func scheduledInstanceStarter(c *client.Client) schedulerengine.Starter {
	return func(ctx context.Context, req schedulerengine.StartRequest) (string, string, error) {
		wfi, err := c.CreateWorkflowInstanceWithInputs(ctx, client.WorkflowInstanceOptions{
			InstanceID: req.InstanceID,
			Queue:      req.Queue,
		}, req.WorkflowName, req.Inputs)
		if err != nil {
			return "", "", err
		}

		return wfi.InstanceID, wfi.ExecutionID, nil
	}
}

// adaptStuckHandler converts the public stuck-task callback into the engine form.
func adaptStuckHandler(h func(TaskStuckInfo)) func(internal.StuckTask) {
	if h == nil {
		return nil
	}

	return func(st internal.StuckTask) {
		h(TaskStuckInfo{
			Kind:                   st.Kind,
			InstanceID:             st.InstanceID,
			ExecutionID:            st.ExecutionID,
			TaskID:                 st.TaskID,
			Queue:                  st.Queue,
			Reason:                 StuckReason(st.Reason),
			Duration:               st.Duration,
			ReplacementGranted:     st.ReplacementGranted,
			MaxReplacementsReached: st.MaxReplacementsReached,
		})
	}
}

// toRateLimits converts the public per-queue limits into the internal form.
func toRateLimits(limits map[workflow.Queue]QueueRateLimit) map[core.Queue]internal.RateLimit {
	if len(limits) == 0 {
		return nil
	}

	out := make(map[core.Queue]internal.RateLimit, len(limits))
	for q, rl := range limits {
		out[q] = internal.RateLimit{PerSecond: rl.PerSecond, Burst: rl.Burst}
	}

	return out
}

func newWorkflowWorker(backend backend.Backend, registry *registry.Registry, options *WorkflowWorkerOptions, mws middleware.Middlewares, hooks middleware.Hooks, drainTimeout, taskTimeout time.Duration, gate *internal.QueueGate, stuckHandler func(internal.StuckTask), maxStuckReplacements int) worker {
	if options == nil {
		options = &DefaultOptions.WorkflowWorkerOptions
	}

	validateQueues(options.WorkflowQueues)

	workflowBatchSize := options.WorkflowBatchSize
	if workflowBatchSize == 0 {
		workflowBatchSize = 1
	}

	workflowWorker := internal.NewWorkflowWorker(backend, registry, internal.WorkflowWorkerOptions{
		WorkerOptions: internal.WorkerOptions{
			Pollers:              options.WorkflowPollers,
			PollingInterval:      options.WorkflowPollingInterval,
			MaxPollingInterval:   resolveMaxPollingInterval(options.MaxWorkflowPollingInterval, notificationsEnabled(backend)),
			BackoffMultiplier:    options.WorkflowPollingBackoffMultiplier,
			MaxParallelTasks:     resolveMaxParallel(options.MaxParallelWorkflowTasks),
			BatchSize:            workflowBatchSize,
			BatchMetric:          metrickeys.WorkflowTaskBatchSize,
			Kind:                 "workflow",
			ClaimDurationMetric:  metrickeys.WorkflowTaskClaimDuration,
			HeartbeatInterval:    options.WorkflowHeartbeatInterval,
			PollTimeout:          options.WorkflowPollTimeout,
			DrainTimeout:         drainTimeout,
			TaskTimeout:          taskTimeout,
			Middlewares:          mws,
			Queues:               options.WorkflowQueues,
			QueueGate:            gate,
			TaskStuckHandler:     stuckHandler,
			MaxStuckReplacements: maxStuckReplacements,
		},
		Hooks:                          hooks,
		WorkflowExecutorCache:          options.WorkflowExecutorCache,
		WorkflowExecutorCacheSize:      options.WorkflowExecutorCacheSize,
		WorkflowExecutorCacheTTL:       options.WorkflowExecutorCacheTTL,
		WorkflowExecutorCachePinWindow: options.WorkflowExecutorCachePinWindow,
	})

	return workflowWorker
}

// Start starts the worker.
//
// To stop the worker, cancel the context passed to Start. To wait for completion of the active
// tasks, call `WaitForCompletion`.
func (w *Worker) Start(ctx context.Context) error {
	w.warnIfOverPoolBudget()

	runCtx, cancel := context.WithCancel(ctx)
	w.runCancel = cancel

	for _, worker := range w.workers {
		if err := worker.Start(runCtx); err != nil {
			// Stop whatever already started: a partial Start must not leave
			// pollers or background goroutines running behind a returned error.
			cancel()
			return fmt.Errorf("starting worker: %w", err)
		}
	}

	return nil
}

// warnIfOverPoolBudget logs a warning when configured task slots plus pollers
// exceed the backend's connection pool, since work then waits on connections
// instead of failing fast.
func (w *Worker) warnIfOverPoolBudget() {
	reporter, ok := w.backend.(backend.PoolConfigReporter)
	if !ok {
		return
	}

	maxOpen := reporter.MaxOpenConnections()
	if maxOpen <= 0 {
		return
	}

	logger := w.backend.Options().Logger
	if logger == nil {
		logger = slog.Default()
	}

	var slots, pollers int
	unlimited := false
	for _, wk := range w.workers {
		budgeted, ok := wk.(interface {
			ConcurrencyBudget() (int, int)
		})
		if !ok {
			continue
		}

		s, p := budgeted.ConcurrencyBudget()
		pollers += p
		if s <= 0 {
			unlimited = true
			continue
		}
		slots += s
	}

	if unlimited {
		logger.Warn("worker task concurrency is unlimited; database connection pool budget cannot be bounded",
			"max_open_conns", maxOpen, "pollers", pollers)
		return
	}

	if slots+pollers > maxOpen {
		logger.Warn("worker concurrency budget exceeds database connection pool",
			"task_slots", slots, "pollers", pollers,
			"required_connections", slots+pollers, "max_open_conns", maxOpen)
	}
}

// WaitForCompletion waits for all active tasks to complete.
//
// If a configured hook implements io.Closer, WaitForCompletion calls Close after
// the workers have drained. Chain hooks use this to finish handing off to their
// targets and to stop their background workers.
func (w *Worker) WaitForCompletion() error {
	for _, worker := range w.workers {
		if err := worker.WaitForCompletion(); err != nil {
			return fmt.Errorf("waiting for worker completion: %w", err)
		}
	}

	for _, hook := range w.hooks {
		if closer, ok := hook.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				return fmt.Errorf("closing hook: %w", err)
			}
		}
	}

	return nil
}

// RegisterWorkflow registers a workflow with the worker's registry.
func (w *Worker) RegisterWorkflow(wf workflow.Workflow, opts ...registry.RegisterOption) error {
	return w.registry.RegisterWorkflow(wf, opts...)
}

// RegisterActivity registers an activity with the worker's registry.
func (w *Worker) RegisterActivity(a workflow.Activity, opts ...registry.RegisterOption) error {
	return w.registry.RegisterActivity(a, opts...)
}

// Registry returns the worker's registry, so optional in-process tooling (such as
// the dashboard package) can list registered workflow/activity names. Do not
// mutate it after workers have started.
func (w *Worker) Registry() *registry.Registry {
	return w.registry
}

// PauseQueue stops this worker from polling the given queue at runtime. Tasks
// already in flight finish normally; new tasks remain in the backend until
// ResumeQueue is called. Pausing an already-paused queue is a no-op.
func (w *Worker) PauseQueue(queue workflow.Queue) error {
	q, err := w.controlQueue(queue)
	if err != nil {
		return err
	}

	w.queueGate.Pause(q)
	return nil
}

// ResumeQueue resumes polling a queue previously paused with PauseQueue.
func (w *Worker) ResumeQueue(queue workflow.Queue) error {
	q, err := w.controlQueue(queue)
	if err != nil {
		return err
	}

	w.queueGate.Resume(q)
	return nil
}

// IsQueuePaused reports whether the given queue is currently paused on this
// worker.
func (w *Worker) IsQueuePaused(queue workflow.Queue) bool {
	return w.queueGate.IsPaused(queue)
}

// SetActivityRateLimit changes the per-queue activity rate limit at runtime.
// PerSecond <= 0 removes the limit (the queue becomes unlimited). The new limit
// takes effect on the next poll and resets the queue's burst bucket.
//
// The limit is per worker process: with N workers the effective ceiling is N
// times the configured rate. Size accordingly, or run a single dedicated
// worker for a strict global cap.
func (w *Worker) SetActivityRateLimit(queue workflow.Queue, limit QueueRateLimit) error {
	q, err := w.controlQueue(queue)
	if err != nil {
		return err
	}
	if len(w.activityRateLimiters) == 0 {
		return fmt.Errorf("worker has no activity worker")
	}

	for _, c := range w.activityRateLimiters {
		c.SetRateLimit(q, internal.RateLimit{PerSecond: limit.PerSecond, Burst: limit.Burst})
	}
	return nil
}

// ClearActivityRateLimit removes any activity rate limit for the given queue.
func (w *Worker) ClearActivityRateLimit(queue workflow.Queue) error {
	return w.SetActivityRateLimit(queue, QueueRateLimit{})
}

// ActivityRateLimit returns the currently configured activity rate limit for
// the given queue.
func (w *Worker) ActivityRateLimit(queue workflow.Queue) (QueueRateLimit, bool) {
	for _, c := range w.activityRateLimiters {
		if rl, ok := c.GetRateLimit(queue); ok {
			return QueueRateLimit{PerSecond: rl.PerSecond, Burst: rl.Burst}, true
		}
	}

	return QueueRateLimit{}, false
}

func validateControlQueue(queue workflow.Queue) (core.Queue, error) {
	q := queue
	if err := core.ValidQueue(q); err != nil {
		return "", fmt.Errorf("invalid queue %q: %w", queue, err)
	}
	return q, nil
}

// workerQueueSet returns the queues a worker polls: the engine defaults plus the
// configured workflow and activity queues. Runtime queue control rejects names
// outside this set, so an arbitrary (but syntactically valid) queue cannot grow
// the pause or rate-limit maps without bound.
func workerQueueSet(queues ...workflow.Queue) []workflow.Queue {
	set := []workflow.Queue{core.QueueDefault, core.QueueSystem}
	for _, q := range queues {
		if !slices.Contains(set, q) {
			set = append(set, q)
		}
	}
	return set
}

// controlQueue validates a runtime queue-control target and requires it to be a
// queue this worker actually polls.
func (w *Worker) controlQueue(queue workflow.Queue) (core.Queue, error) {
	q, err := validateControlQueue(queue)
	if err != nil {
		return "", err
	}
	if !slices.Contains(w.queues, q) {
		return "", fmt.Errorf("unknown queue %q: not configured on this worker", queue)
	}
	return q, nil
}

// validateQueues panics if any configured queue name is invalid. Worker
// construction already panics on internal registration errors, so this keeps the
// same fail-fast behavior for misconfigured queue names.
func validateQueues(queues []workflow.Queue) {
	for _, q := range queues {
		if err := core.ValidQueue(q); err != nil {
			panic(fmt.Errorf("invalid worker queue %q: %w", q, err))
		}
	}
}
