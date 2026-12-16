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
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/common/metrickeys"
	"github.com/denisaditya0/go-workflows/internal/signals"
	"github.com/denisaditya0/go-workflows/internal/systemworkflows"
	internal "github.com/denisaditya0/go-workflows/internal/workerengine"
	"github.com/denisaditya0/go-workflows/middleware"
	"github.com/denisaditya0/go-workflows/registry"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/workflow"
)

type Worker struct {
	backend backend.Backend

	registry *registry.Registry

	workers []worker

	hooks middleware.Hooks

	scheduler *scheduler.Scheduler
}

type worker interface {
	Start(context.Context) error
	WaitForCompletion() error
}

// New creates a worker that processes workflows and activities.
func New(backend backend.Backend, options *Options) *Worker {
	registry := registry.New()

	if options == nil {
		options = &DefaultOptions
	}

	workflowWorker := newWorkflowWorker(backend, registry, &options.WorkflowWorkerOptions, options.Middlewares, options.Hooks, options.DrainTimeout, options.TaskTimeout)
	activityWorker := newActivityWorker(backend, registry, &options.ActivityWorkerOptions, options.Middlewares, options.DrainTimeout, options.TaskTimeout)

	workers := []worker{workflowWorker, activityWorker}

	var sched *scheduler.Scheduler
	if options.Scheduler != nil {
		schedOpts := *options.Scheduler
		if len(options.Middlewares) > 0 {
			// Let the embedded scheduler's internal client observe scheduled
			// instance creation through the same middleware as the worker.
			schedOpts.ClientOptions = append(
				append([]client.Option(nil), schedOpts.ClientOptions...),
				client.WithMiddleware(options.Middlewares...),
			)
		}

		var err error
		sched, err = scheduler.New(backend, &schedOpts)
		if err != nil {
			panic(fmt.Errorf("starting built-in scheduler: %w", err))
		}
		workers = append(workers, sched)
	}

	if backend.Options().RetentionPeriod > 0 {
		workers = append(workers, internal.NewRetentionWorker(backend))
	}

	// Register internal activities
	w := newWorker(backend, registry, workers)
	w.hooks = options.Hooks
	w.scheduler = sched
	return w
}

// NewWorkflowWorker creates a worker that only processes workflows.
func NewWorkflowWorker(backend backend.Backend, options *WorkflowWorkerOptions) *Worker {
	registry := registry.New()

	return newWorker(backend, registry, []worker{newWorkflowWorker(backend, registry, options, nil, nil, 0, 0)})
}

// NewActivityWorker creates a worker that only processes activities.
func NewActivityWorker(backend backend.Backend, options *ActivityWorkerOptions) *Worker {
	registry := registry.New()

	return newWorker(backend, registry, []worker{newActivityWorker(backend, registry, options, nil, 0, 0)})
}

func newWorker(backend backend.Backend, registry *registry.Registry, workers []worker) *Worker {
	// Register system activites and workflows
	if err := registry.RegisterActivity(&signals.Activities{Signaler: client.New(backend)}); err != nil {
		panic(fmt.Errorf("registering internal activities: %w", err))
	}

	if err := registry.RegisterActivity(&systemworkflows.Activities{Backend: backend}); err != nil {
		panic(fmt.Errorf("registering internal activities: %w", err))
	}

	if err := registry.RegisterWorkflow(systemworkflows.ExpireWorkflowInstances); err != nil {
		panic(fmt.Errorf("registering internal workflow: %w", err))
	}

	return &Worker{
		backend: backend,

		workers:  workers,
		registry: registry,
	}
}

func newActivityWorker(backend backend.Backend, registry *registry.Registry, options *ActivityWorkerOptions, mws middleware.Middlewares, drainTimeout, taskTimeout time.Duration) worker {
	if options == nil {
		options = &DefaultOptions.ActivityWorkerOptions
	}

	validateQueues(options.ActivityQueues)

	activityBatchSize := options.ActivityBatchSize
	if activityBatchSize == 0 {
		activityBatchSize = 1
	}

	activityWorker := internal.NewActivityWorker(backend, registry, clock.New(), internal.WorkerOptions{
		Pollers:             options.ActivityPollers,
		PollingInterval:     options.ActivityPollingInterval,
		MaxPollingInterval:  resolveMaxPollingInterval(options.MaxActivityPollingInterval, taskReady(backend)),
		BackoffMultiplier:   options.ActivityPollingBackoffMultiplier,
		MaxParallelTasks:    resolveMaxParallel(options.MaxParallelActivityTasks),
		BatchSize:           activityBatchSize,
		BatchMetric:         metrickeys.ActivityTaskBatchClaimed,
		ClaimDurationMetric: metrickeys.ActivityTaskClaimDuration,
		HeartbeatInterval:   options.ActivityHeartbeatInterval,
		PollTimeout:         options.ActivityPollTimeout,
		DrainTimeout:        drainTimeout,
		TaskTimeout:         taskTimeout,
		Middlewares:         mws,
		Queues:              options.ActivityQueues,
		RateLimits:          toRateLimits(options.ActivityRateLimits),
	})

	return activityWorker
}

// toRateLimits converts the public per-queue limits into the internal form.
func toRateLimits(limits map[workflow.Queue]QueueRateLimit) map[core.Queue]internal.RateLimit {
	if len(limits) == 0 {
		return nil
	}

	out := make(map[core.Queue]internal.RateLimit, len(limits))
	for q, rl := range limits {
		out[core.Queue(q)] = internal.RateLimit{PerSecond: rl.PerSecond, Burst: rl.Burst}
	}

	return out
}

func newWorkflowWorker(backend backend.Backend, registry *registry.Registry, options *WorkflowWorkerOptions, mws middleware.Middlewares, hooks middleware.Hooks, drainTimeout, taskTimeout time.Duration) worker {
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
			Pollers:             options.WorkflowPollers,
			PollingInterval:     options.WorkflowPollingInterval,
			MaxPollingInterval:  resolveMaxPollingInterval(options.MaxWorkflowPollingInterval, taskReady(backend)),
			BackoffMultiplier:   options.WorkflowPollingBackoffMultiplier,
			MaxParallelTasks:    resolveMaxParallel(options.MaxParallelWorkflowTasks),
			BatchSize:           workflowBatchSize,
			BatchMetric:         metrickeys.WorkflowTaskBatchClaimed,
			ClaimDurationMetric: metrickeys.WorkflowTaskClaimDuration,
			HeartbeatInterval:   options.WorkflowHeartbeatInterval,
			PollTimeout:         options.WorkflowPollTimeout,
			DrainTimeout:        drainTimeout,
			TaskTimeout:         taskTimeout,
			Middlewares:         mws,
			Queues:              options.WorkflowQueues,
		},
		Hooks:                     hooks,
		WorkflowExecutorCache:     options.WorkflowExecutorCache,
		WorkflowExecutorCacheSize: options.WorkflowExecutorCacheSize,
		WorkflowExecutorCacheTTL:  options.WorkflowExecutorCacheTTL,
	})

	return workflowWorker
}

// Start starts the worker.
//
// To stop the worker, cancel the context passed to Start. To wait for completion of the active
// tasks, call `WaitForCompletion`.
func (w *Worker) Start(ctx context.Context) error {
	for _, worker := range w.workers {
		if err := worker.Start(ctx); err != nil {
			return fmt.Errorf("starting worker: %w", err)
		}
	}

	return nil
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

// Scheduler returns the embedded scheduler, or nil if the worker was created
// without one. It can be used to manage schedules from the same process.
func (w *Worker) Scheduler() *scheduler.Scheduler {
	return w.scheduler
}

// Registry returns the worker's registry, so optional in-process tooling (such as
// the dashboard package) can list registered workflow/activity names. Do not
// mutate it after workers have started.
func (w *Worker) Registry() *registry.Registry {
	return w.registry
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
