package workerengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/common/log"
	im "github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowengine"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/registry"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor/cache"
)

type WorkflowWorkerOptions struct {
	WorkerOptions

	// Hooks observes events as they are appended to a workflow instance's history.
	// Hooks are invoked after the task is committed, never during replay. See the
	// middleware package documentation.
	Hooks middleware.Hooks

	WorkflowExecutorCache     executor.Cache
	WorkflowExecutorCacheSize int
	WorkflowExecutorCacheTTL  time.Duration

	// WorkflowExecutorCachePinWindow bounds how long an active workflow's executor
	// stays cached until its next task is due. <= 0 disables pinning.
	WorkflowExecutorCachePinWindow time.Duration
}

func NewWorkflowWorker(
	b backend.Backend,
	registry *registry.Registry,
	options WorkflowWorkerOptions,
) *Worker[backend.WorkflowTask, executor.ExecutionResult] {
	if options.WorkflowExecutorCache == nil {
		options.WorkflowExecutorCache = cache.NewWorkflowExecutorLRUCache(b.Metrics(), options.WorkflowExecutorCacheSize, options.WorkflowExecutorCacheTTL)
	}

	tw := &WorkflowTaskWorker{
		backend:     b,
		registry:    registry,
		cache:       options.WorkflowExecutorCache,
		logger:      b.Options().Logger,
		middlewares: options.Middlewares,
		hooks:       options.Hooks,
		pinWindow:   options.WorkflowExecutorCachePinWindow,
	}

	return NewWorker(b, tw, &options.WorkerOptions)
}

type WorkflowTaskWorker struct {
	backend     backend.Backend
	registry    *registry.Registry
	cache       executor.Cache
	logger      *slog.Logger
	middlewares middleware.Middlewares
	hooks       middleware.Hooks

	// pinWindow bounds executor pinning until the next due task; <= 0 disables it.
	pinWindow time.Duration
}

func (wtw *WorkflowTaskWorker) Start(ctx context.Context, queues []core.Queue) error {
	if err := wtw.backend.PrepareWorkflowQueues(ctx, queues); err != nil {
		return fmt.Errorf("preparing workflow queues: %w", err)
	}

	// Started only after the queues are ready, so a failed Start does not leave a
	// cache-eviction goroutine behind.
	if wtw.cache != nil {
		go wtw.cache.StartEviction(ctx)
	}

	return nil
}

func (wtw *WorkflowTaskWorker) evictCachedExecutor(ctx context.Context, instance *core.WorkflowInstance, logger *slog.Logger) {
	if wtw.cache == nil {
		return
	}

	if err := wtw.cache.Evict(ctx, instance); err != nil {
		logger.ErrorContext(ctx, "could not evict workflow executor from cache", "error", err)
	}
}

// Complete implements TaskWorker.
func (wtw *WorkflowTaskWorker) Complete(ctx context.Context, result *executor.ExecutionResult, t *backend.WorkflowTask) error {
	logger := wtw.logger.With(
		slog.String(log.TaskIDKey, t.ID),
		slog.String(log.InstanceIDKey, t.WorkflowInstance.InstanceID),
		slog.String(log.ExecutionIDKey, t.WorkflowInstance.ExecutionID),
	)

	state := result.State
	if state == core.WorkflowInstanceStateFinished || state == core.WorkflowInstanceStateContinuedAsNew {
		if t.WorkflowInstanceState != state {
			// If the workflow is now finished, record
			wtw.backend.Metrics().Counter(metrickeys.WorkflowInstanceFinished, metrics.Tags{
				metrickeys.SubWorkflow:    fmt.Sprint(t.WorkflowInstance.SubWorkflow()),
				metrickeys.ContinuedAsNew: fmt.Sprint(state == core.WorkflowInstanceStateContinuedAsNew),
			}, 1)
		}

		// Workflow is finished, explicitly evict from cache (if one is used)
		wtw.evictCachedExecutor(ctx, t.WorkflowInstance, logger)
	}

	wtw.backend.Metrics().Counter(metrickeys.ActivityTaskScheduled, metrics.Tags{}, int64(len(result.ActivityEvents)))

	if err := wtw.backend.CompleteWorkflowTask(
		ctx, t, state, result.Executed, result.ActivityEvents, result.TimerEvents, result.WorkflowEvents); err != nil {
		logger.ErrorContext(ctx, "could not complete workflow task", "error", err)
		// The executor has already advanced in memory. Evict it so the retry replays
		// committed history instead of failing with "older history than current state".
		wtw.evictCachedExecutor(ctx, t.WorkflowInstance, logger)
		return fmt.Errorf("completing workflow task: %w", err)
	}

	// Hooks observe the events that were just appended to history. They run after
	// the commit, so they never see replayed history. Only result.Executed are
	// newly committed here: incoming pending events are transitioned into history
	// as part of this same task, and client- or activity-originated events are
	// observed once they are committed by this workflow task.
	if len(wtw.hooks) > 0 {
		for _, ev := range result.Executed {
			wtw.hooks.WorkflowEvent(ctx, &middleware.Event{
				Instance:     t.WorkflowInstance,
				Queue:        t.Queue,
				WorkflowName: result.WorkflowName,
				History:      ev,
			})
		}
	}

	// Keep the executor cached until its next task (a timer or retry) so an idle
	// workflow does not replay its whole history on the next task. Capacity
	// eviction still wins.
	if state == core.WorkflowInstanceStateActive {
		wtw.pinExecutorUntilNextTask(ctx, t.WorkflowInstance, logger)
	}

	return nil
}

// pinMargin is added to the next due time so the executor is still cached when
// the task is actually claimed (claim latency, clock granularity).
const pinMargin = 10 * time.Second

// pinExecutorUntilNextTask extends the cached executor's TTL to its next due
// task, bounded by pinWindow. It is advisory: caches without Pinner, backends
// without due hints, or an unknown due time are all no-ops.
func (wtw *WorkflowTaskWorker) pinExecutorUntilNextTask(ctx context.Context, instance *core.WorkflowInstance, logger *slog.Logger) {
	if wtw.pinWindow <= 0 || wtw.cache == nil {
		return
	}

	pinner, ok := wtw.cache.(executor.Pinner)
	if !ok {
		return
	}

	dueSource, ok := wtw.backend.(backend.WorkflowTaskDueForInstance)
	if !ok {
		return
	}

	due, err := dueSource.NextWorkflowTaskDueForInstance(ctx, instance)
	if err != nil {
		logger.DebugContext(ctx, "could not determine next workflow task due time", "error", err)
		return
	}
	if due.IsZero() {
		return
	}

	until := due.Add(pinMargin)
	if maxUntil := time.Now().Add(wtw.pinWindow); until.After(maxUntil) {
		until = maxUntil
	}

	if err := pinner.PinUntil(ctx, instance, until); err != nil {
		logger.DebugContext(ctx, "could not pin workflow executor", "error", err)
	}
}

func (wtw *WorkflowTaskWorker) Execute(ctx context.Context, t *backend.WorkflowTask) (*executor.ExecutionResult, error) {
	// The backend may have already decided to quarantine this task: its lease expired
	// without completing too many times (a hard-crash loop that never returns an error).
	// Fail it without running the workflow code so the loop is broken.
	if t.Quarantined {
		wtw.backend.Metrics().Counter(metrickeys.WorkflowTaskFailed, metrics.Tags{}, 1)
		wtw.logger.ErrorContext(ctx, "quarantining workflow: task repeatedly failed to make progress",
			log.InstanceIDKey, t.WorkflowInstance.InstanceID,
			log.ExecutionIDKey, t.WorkflowInstance.ExecutionID)

		return &executor.ExecutionResult{
			State:    core.WorkflowInstanceStateFinished,
			Executed: []*history.Event{terminalFailureEvent(t, errors.New("workflow task repeatedly failed to make progress"))},
		}, nil
	}

	// Record how long this task was in the queue
	firstEvent := t.NewEvents[0]
	var scheduledAt time.Time
	if firstEvent.Type == history.EventType_TimerFired {
		timerFiredAttributes := firstEvent.Attributes.(*history.TimerFiredAttributes)
		scheduledAt = timerFiredAttributes.At // Use the timestamp of the timer fired event as the schedule time
	} else {
		scheduledAt = firstEvent.Timestamp // Use the timestamp of the first event as the schedule time
	}

	eventName := fmt.Sprint(firstEvent.Type)

	timeInQueue := time.Since(scheduledAt)
	wtw.backend.Metrics().Timing(metrickeys.WorkflowTaskDelay, metrics.Tags{
		metrickeys.EventName: eventName,
	}, timeInQueue)

	timer := im.NewTimer(wtw.backend.Metrics(), metrickeys.WorkflowTaskProcessed, metrics.Tags{
		metrickeys.EventName: eventName,
	})

	params := &middleware.WorkflowTaskParams{Task: t}

	err := wtw.middlewares.ExecuteWorkflowTask(ctx, params, func(ctx context.Context) error {
		exec, release, err := wtw.getExecutor(ctx, t)
		if err != nil {
			return fmt.Errorf("getting executor: %w", err)
		}
		defer release()

		result, err := exec.ExecuteTask(ctx, t)
		if err != nil {
			params.Err = err
			return fmt.Errorf("executing task: %w", err)
		}

		params.Result = result

		return nil
	})

	// Only record the time spent in the workflow code
	timer.Stop()

	if err != nil {
		// A middleware that returned without calling next is a programming error,
		// not a workflow failure: leave the task for its lease to retry instead of
		// counting it toward quarantine.
		if errors.Is(err, middleware.ErrShortCircuit) {
			return nil, err
		}

		// Any error may have left the cached executor partially advanced; drop it so the
		// next attempt replays from committed history.
		wtw.evictCachedExecutor(ctx, t.WorkflowInstance, wtw.logger)

		// A cancellation (e.g. shutdown/drain or a failed heartbeat) is not a poison
		// failure and must never count toward quarantine.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}

		quarantined, recErr := wtw.recordTaskFailure(ctx, t)
		if recErr != nil {
			wtw.logger.ErrorContext(ctx, "could not record workflow task failure", "error", recErr)
		}

		if quarantined {
			wtw.backend.Metrics().Counter(metrickeys.WorkflowTaskFailed, metrics.Tags{}, 1)
			wtw.logger.ErrorContext(ctx, "quarantining workflow after repeated task failures",
				log.InstanceIDKey, t.WorkflowInstance.InstanceID,
				log.ExecutionIDKey, t.WorkflowInstance.ExecutionID,
				"error", err)

			// Mark the task so the backend persists the quarantine marker, then fail the
			// instance through the normal completion path so its history and promoted
			// error column stay consistent, and it stops being scheduled.
			t.Quarantined = true
			return &executor.ExecutionResult{
				State:    core.WorkflowInstanceStateFinished,
				Executed: []*history.Event{terminalFailureEvent(t, err)},
			}, nil
		}

		return nil, err
	}

	if params.Result == nil {
		return nil, fmt.Errorf("%w: workflow middleware returned without a result", middleware.ErrShortCircuit)
	}

	return params.Result, nil
}

// recordTaskFailure increments the instance's consecutive task-failure count when the
// backend supports it, and reports whether the instance has reached the quarantine
// threshold. It is a no-op when quarantining is disabled (MaxWorkflowTaskAttempts <= 0).
func (wtw *WorkflowTaskWorker) recordTaskFailure(ctx context.Context, t *backend.WorkflowTask) (bool, error) {
	if wtw.backend.Options().MaxWorkflowTaskAttempts <= 0 {
		return false, nil
	}

	recorder, ok := wtw.backend.(backend.WorkflowTaskFailureRecorder)
	if !ok {
		return false, nil
	}

	return recorder.RecordWorkflowTaskFailure(ctx, t)
}

// terminalFailureEvent builds the WorkflowExecutionFinished event used to quarantine
// an instance. The sequence id continues from the task's last sequence id because no
// events are executed on this failure path.
func terminalFailureEvent(t *backend.WorkflowTask, cause error) *history.Event {
	return history.NewHistoryEvent(
		t.LastSequenceID+1,
		time.Now(),
		history.EventType_WorkflowExecutionFinished,
		&history.ExecutionCompletedAttributes{
			Error: workflowerrors.FromError(cause),
		},
	)
}

func (wtw *WorkflowTaskWorker) Extend(ctx context.Context, t *backend.WorkflowTask) error {
	return wtw.backend.ExtendWorkflowTask(ctx, t)
}

// claim implements taskClaimer. When the backend can claim and hint in one call,
// the next due time comes back with the tasks; otherwise the plain claim is used
// and the rescan budget covers the delay.
func (wtw *WorkflowTaskWorker) claim(
	ctx context.Context,
	queues []core.Queue,
	limit int,
) ([]*backend.WorkflowTask, time.Time, error) {
	if c, ok := wtw.backend.(backend.WorkflowTaskClaimer); ok {
		claim, err := c.ClaimWorkflowTasks(ctx, queues, limit)
		return claim.Tasks, claim.NextDue, err
	}

	if limit > 1 {
		tasks, err := wtw.GetBatch(ctx, queues, limit)
		return tasks, time.Time{}, err
	}

	task, err := wtw.Get(ctx, queues)
	if task == nil {
		return nil, time.Time{}, err
	}

	return []*backend.WorkflowTask{task}, time.Time{}, err
}

func (wtw *WorkflowTaskWorker) Get(ctx context.Context, queues []core.Queue) (*backend.WorkflowTask, error) {
	t, err := wtw.backend.GetWorkflowTask(ctx, queues)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}

		return nil, err
	}

	return t, nil
}

// GetBatch claims up to limit workflow tasks in one round-trip when the backend
// supports batching, otherwise it falls back to claiming one at a time.
func (wtw *WorkflowTaskWorker) GetBatch(ctx context.Context, queues []core.Queue, limit int) ([]*backend.WorkflowTask, error) {
	if bg, ok := wtw.backend.(backend.WorkflowTaskBatchGetter); ok {
		tasks, err := bg.GetWorkflowTasks(ctx, queues, limit)
		if err != nil && errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		return tasks, err
	}

	tasks := make([]*backend.WorkflowTask, 0, limit)
	for len(tasks) < limit {
		t, err := wtw.Get(ctx, queues)
		if err != nil {
			return tasks, err
		}
		if t == nil {
			break
		}
		tasks = append(tasks, t)
	}
	return tasks, nil
}

func (wtw *WorkflowTaskWorker) getExecutor(ctx context.Context, t *backend.WorkflowTask) (executor.WorkflowExecutor, func(), error) {
	create := func() (executor.WorkflowExecutor, error) {
		return workflowengine.NewExecutor(
			wtw.logger.With(
				slog.String(log.InstanceIDKey, t.WorkflowInstance.InstanceID),
				slog.String(log.ExecutionIDKey, t.WorkflowInstance.ExecutionID),
			),
			wtw.registry,
			wtw.backend.Options().Converter,
			wtw.backend.Options().ContextPropagators,
			wtw.backend,
			t.WorkflowInstance,
			t.Metadata,
			clock.New(),
			wtw.backend.Options().MaxHistorySize,
			wtw.backend.Options().MaxHistoryBytes,
		)
	}

	// Caches that implement AcquiringCache pin the executor against eviction for
	// as long as the task holds it, so TTL/capacity eviction cannot close it
	// mid-ExecuteTask.
	if ac, ok := wtw.cache.(executor.AcquiringCache); ok {
		e, release, err := ac.Acquire(ctx, t.WorkflowInstance, create)
		if err != nil {
			return nil, nil, fmt.Errorf("creating workflow task executor: %w", err)
		}
		return e, release, nil
	}

	// Try to get a cached executor
	e, ok, err := wtw.cache.Get(ctx, t.WorkflowInstance)
	if err != nil {
		wtw.logger.ErrorContext(ctx, "could not get cached workflow task executor", "error", err)
	}

	if !ok {
		e, err = create()
		if err != nil {
			return nil, nil, fmt.Errorf("creating workflow task executor: %w", err)
		}
	}

	// Cache executor instance for future continuation tasks, or refresh last access time
	if err := wtw.cache.Store(ctx, t.WorkflowInstance, e); err != nil {
		wtw.logger.ErrorContext(ctx, "error while caching workflow task executor:", "error", err)
	}

	return e, func() {}, nil
}
