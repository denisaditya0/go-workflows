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
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/activityengine"
	im "github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/registry"
)

func NewActivityWorker(
	b backend.Backend,
	registry *registry.Registry,
	clock clock.Clock,
	options WorkerOptions,
) *Worker[backend.ActivityTask, history.Event] {
	var hb backend.ActivityHeartbeatRecorder
	if r, ok := b.(backend.ActivityHeartbeatRecorder); ok {
		hb = r
	}

	ae := activityengine.NewExecutor(
		b.Options().Logger,
		b.Options().Converter,
		b.Options().ContextPropagators,
		registry,
		hb,
		activityengine.WithMetrics(b.Metrics()),
	)

	tw := &ActivityTaskWorker{
		backend:              b,
		activityTaskExecutor: ae,
		clock:                clock,
		logger:               b.Options().Logger,
		middlewares:          options.Middlewares,
		rateLimiter:          newRateLimiter(options.RateLimits, time.Now()),
	}

	return NewWorker(b, tw, &options)
}

type ActivityTaskWorker struct {
	backend              backend.Backend
	activityTaskExecutor *activityengine.Executor
	clock                clock.Clock
	logger               *slog.Logger
	middlewares          middleware.Middlewares
	rateLimiter          *rateLimiter
}

func (atw *ActivityTaskWorker) Complete(ctx context.Context, result *history.Event, task *backend.ActivityTask) error {
	if err := atw.backend.CompleteActivityTask(ctx, task, result); err != nil {
		atw.backend.Options().Logger.Error("completing activity task", "error", err)
		return fmt.Errorf("completing activity task: %w", err)
	}

	return nil
}

func (atw *ActivityTaskWorker) Start(ctx context.Context, queues []core.Queue) error {
	if err := atw.backend.PrepareActivityQueues(ctx, queues); err != nil {
		return fmt.Errorf("preparing activity queues: %w", err)
	}

	return nil
}

func (atw *ActivityTaskWorker) Execute(ctx context.Context, task *backend.ActivityTask) (*history.Event, error) {
	a := task.Event.Attributes.(*history.ActivityScheduledAttributes)
	ametrics := atw.backend.Metrics().WithTags(metrics.Tags{metrickeys.ActivityName: a.Name})

	// Record how long this task was in the queue
	scheduledAt := task.Event.Timestamp
	timeInQueue := time.Since(scheduledAt)
	ametrics.Timing(metrickeys.ActivityTaskDelay, metrics.Tags{}, timeInQueue)

	timer := im.NewTimer(ametrics, metrickeys.ActivityTaskProcessed, metrics.Tags{})
	defer timer.Stop()

	params := &middleware.ActivityTaskParams{Task: task}

	var event *history.Event
	err := atw.middlewares.ExecuteActivity(ctx, params, func(ctx context.Context) error {
		result, execErr := atw.activityTaskExecutor.ExecuteActivity(ctx, task)
		params.Result = result
		params.Err = execErr
		if ctx.Err() != nil {
			// The task context was canceled (drain, task timeout, or lost lease).
			// Abort without reporting a spurious ActivityFailed event.
			return ctx.Err()
		}
		if execErr != nil {
			ametrics.Counter(metrickeys.ActivityTaskFailed, metrics.Tags{}, 1)
		}
		event = atw.resultToEvent(task.Event.ScheduleEventID, result, execErr)

		return nil
	})
	if err != nil {
		return nil, err
	}

	if event == nil {
		return nil, fmt.Errorf("%w: activity middleware returned without a result", middleware.ErrShortCircuit)
	}

	return event, nil
}

// claim implements taskClaimer. Activity claims are bounded by leases; the
// backend returns the next one to expire with the claim when it can.
func (atw *ActivityTaskWorker) claim(
	ctx context.Context,
	queues []core.Queue,
	limit int,
) ([]*backend.ActivityTask, time.Time, error) {
	if c, ok := atw.backend.(backend.ActivityTaskClaimer); ok {
		if atw.rateLimiter == nil {
			claim, err := c.ClaimActivityTasks(ctx, queues, limit)
			return claim.Tasks, claim.NextDue, err
		}

		// Only ask for work from queues we are willing to start right now.
		// Claiming a task we would then have to wait on holds its lease and a
		// worker slot for no reason.
		now := time.Now()
		allowed := atw.rateLimiter.allow(queues, now)
		if len(allowed) == 0 {
			// Every queue is throttled. The poller learns when a token refills
			// from nextTokenWait, so there is no hint to return here.
			return nil, time.Time{}, nil
		}

		// Never claim more work than we may start in this poll.
		if capacity := atw.rateLimiter.capacity(allowed, now); capacity >= 0 && capacity < limit {
			limit = capacity
		}
		if limit <= 0 {
			return nil, time.Time{}, nil
		}

		claim, err := c.ClaimActivityTasks(ctx, allowed, limit)
		if err != nil {
			return nil, time.Time{}, err
		}

		for _, task := range claim.Tasks {
			atw.rateLimiter.consume(task.Queue, now)
		}

		return claim.Tasks, claim.NextDue, nil
	}

	if limit > 1 {
		tasks, err := atw.GetBatch(ctx, queues, limit)
		return tasks, time.Time{}, err
	}

	task, err := atw.Get(ctx, queues)
	if task == nil {
		return nil, time.Time{}, err
	}

	return []*backend.ActivityTask{task}, time.Time{}, err
}

// nextTokenWait implements rateLimitWaiter so an idle poller waits for the next
// rate-limit token instead of backing off past it.
func (atw *ActivityTaskWorker) nextTokenWait(queues []core.Queue, now time.Time) time.Duration {
	if atw.rateLimiter == nil {
		return 0
	}

	return atw.rateLimiter.nextTokenWait(queues, now)
}

func (atw *ActivityTaskWorker) Extend(ctx context.Context, task *backend.ActivityTask) error {
	return atw.backend.ExtendActivityTask(ctx, task)
}

// SetRateLimit changes a queue's rate limit at runtime. PerSecond <= 0 removes
// the limit (the queue becomes unlimited).
func (atw *ActivityTaskWorker) SetRateLimit(queue core.Queue, limit RateLimit) {
	if atw.rateLimiter == nil {
		return
	}
	atw.rateLimiter.setLimit(queue, limit, time.Now())
}

// GetRateLimit returns the configured limit for a queue, if any.
func (atw *ActivityTaskWorker) GetRateLimit(queue core.Queue) (RateLimit, bool) {
	if atw.rateLimiter == nil {
		return RateLimit{}, false
	}
	return atw.rateLimiter.getLimit(queue)
}

func (atw *ActivityTaskWorker) Get(ctx context.Context, queues []core.Queue) (*backend.ActivityTask, error) {
	if atw.rateLimiter == nil {
		return atw.backend.GetActivityTask(ctx, queues)
	}

	// Only ask for work from queues we are willing to start right now. Claiming a
	// task we then have to wait on would hold its lease and a worker slot.
	allowed := atw.rateLimiter.allow(queues, time.Now())
	if len(allowed) == 0 {
		if err := waitForRateLimit(ctx); err != nil {
			return nil, err
		}

		return nil, nil
	}

	task, err := atw.backend.GetActivityTask(ctx, allowed)
	if err != nil || task == nil {
		return task, err
	}

	atw.rateLimiter.consume(task.Queue, time.Now())

	return task, nil
}

// GetBatch claims up to limit activity tasks in one round-trip when the backend
// supports batching, otherwise it falls back to claiming one at a time.
func (atw *ActivityTaskWorker) GetBatch(ctx context.Context, queues []core.Queue, limit int) ([]*backend.ActivityTask, error) {
	if atw.rateLimiter != nil {
		now := time.Now()

		allowed := atw.rateLimiter.allow(queues, now)
		if len(allowed) == 0 {
			if err := waitForRateLimit(ctx); err != nil {
				return nil, err
			}

			return nil, nil
		}

		queues = allowed

		// Do not claim more work than we may start.
		if capacity := atw.rateLimiter.capacity(allowed, now); capacity >= 0 && capacity < limit {
			limit = capacity
		}

		if limit <= 0 {
			if err := waitForRateLimit(ctx); err != nil {
				return nil, err
			}

			return nil, nil
		}
	}

	tasks, err := atw.claimBatch(ctx, queues, limit)
	if err != nil || atw.rateLimiter == nil {
		return tasks, err
	}

	now := time.Now()
	for _, t := range tasks {
		atw.rateLimiter.consume(t.Queue, now)
	}

	return tasks, nil
}

func (atw *ActivityTaskWorker) claimBatch(ctx context.Context, queues []core.Queue, limit int) ([]*backend.ActivityTask, error) {
	if bg, ok := atw.backend.(backend.ActivityTaskBatchGetter); ok {
		return bg.GetActivityTasks(ctx, queues, limit)
	}

	tasks := make([]*backend.ActivityTask, 0, limit)
	for len(tasks) < limit {
		t, err := atw.backend.GetActivityTask(ctx, queues)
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

func (atw *ActivityTaskWorker) resultToEvent(scheduleEventID int64, result payload.Payload, err error) *history.Event {
	if err != nil {
		persisted := workflowerrors.FromError(err)

		// Stack traces stay in the process log: they reveal paths and internals,
		// and this error is written to durable history.
		var panicErr *workflowerrors.PanicError
		if errors.As(err, &panicErr) {
			atw.logger.Error("activity panicked",
				"error", panicErr.Error(),
				"stack", panicErr.Stack(),
			)
		}
		if persisted != nil {
			persisted.Stacktrace = ""
		}

		return history.NewPendingEvent(
			atw.clock.Now(),
			history.EventType_ActivityFailed,
			&history.ActivityFailedAttributes{
				Error: persisted,
			},
			history.ScheduleEventID(scheduleEventID),
		)
	}

	return history.NewPendingEvent(
		atw.clock.Now(),
		history.EventType_ActivityCompleted,
		&history.ActivityCompletedAttributes{
			Result: result,
		},
		history.ScheduleEventID(scheduleEventID))
}
