package workerengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/metrics"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/middleware"
)

type TaskWorker[Task, Result any] interface {
	Start(context.Context, []core.Queue) error
	Get(context.Context, []core.Queue) (*Task, error)
	// GetBatch claims up to limit tasks in one round-trip. The worker only calls it
	// when BatchSize > 1; backends without batch support may return fewer tasks.
	GetBatch(context.Context, []core.Queue, int) ([]*Task, error)
	Extend(context.Context, *Task) error
	Execute(context.Context, *Task) (*Result, error)
	Complete(context.Context, *Result, *Task) error
}

// taskDueReporter is implemented by task workers whose backend can report when
// the next task may become claimable. The poller sleeps exactly until then
// instead of the idle backoff, which would otherwise delay timers, retry sleeps
// and reclaimed leases by up to MaxPollingInterval.
type taskDueReporter interface {
	nextDue(ctx context.Context, queues []core.Queue) (time.Time, error)
}

// rateLimitWaiter is implemented by task workers that gate claims with a local
// token bucket. The poller waits for the next token instead of backing off past
// it, so a low-rate queue is not reduced to one poll per backoff interval.
type rateLimitWaiter interface {
	nextTokenWait(queues []core.Queue, now time.Time) time.Duration
}

type Worker[Task, TaskResult any] struct {
	options *WorkerOptions

	tw TaskWorker[Task, TaskResult]

	taskQueue *workQueue[Task]

	// queueGate filters runtime-paused queues out of polling. It is shared with
	// the other engine worker so pausing a queue applies to workflow and
	// activity polling alike.
	queueGate *QueueGate

	// batchSize is the maximum number of tasks claimed per poll. 1 disables batching.
	batchSize int

	metrics metrics.Client

	logger *slog.Logger

	// ready, when non-nil, receives a signal when new work may be available so the
	// poller can wake immediately instead of waiting for the poll interval.
	ready <-chan struct{}

	pollersWg sync.WaitGroup

	dispatcherDone chan struct{}

	// drainCtx is the parent of in-flight task contexts. It is canceled when
	// shutdown exceeds DrainTimeout so stuck tasks can observe cancellation.
	drainCtx    context.Context
	drainCancel context.CancelFunc

	// stuckReplacements counts stuck tasks that were granted a replacement slot
	// and are still running. Bounded by options.MaxStuckReplacements.
	stuckReplacements atomic.Int32
}

type WorkerOptions struct {
	Pollers int

	MaxParallelTasks int

	HeartbeatInterval time.Duration

	PollingInterval time.Duration

	// MaxPollingInterval is the upper bound for adaptive polling backoff.
	// When set (> 0), the polling interval increases on consecutive empty polls
	// and resets to PollingInterval when a task is found.
	// Must be >= PollingInterval (clamped automatically if lower).
	// 0 means no backoff (fixed PollingInterval, default behavior).
	MaxPollingInterval time.Duration

	// BackoffMultiplier controls how fast the interval grows on empty polls.
	// Defaults to 2.0 if MaxPollingInterval is set.
	BackoffMultiplier float64

	// Middlewares wraps task execution. The first middleware is outermost. See the
	// middleware package documentation for the determinism constraints.
	Middlewares middleware.Middlewares

	// PollTimeout bounds a single poll attempt. Defaults to 30s.
	PollTimeout time.Duration

	// DrainTimeout bounds how long WaitForCompletion waits for in-flight tasks
	// before canceling them. 0 waits indefinitely.
	DrainTimeout time.Duration

	// TaskTimeout bounds a single task's processing, including its backend
	// calls. 0 leaves task contexts cancel-only.
	TaskTimeout time.Duration

	// Queues is the set of queues this worker consumes.
	Queues []core.Queue

	// QueueGate tracks runtime-paused queues. Nil creates an empty gate; pass a
	// shared gate to pause workflow and activity polling together.
	QueueGate *QueueGate

	// BatchSize is the maximum number of tasks claimed per poll. Values below 2
	// disable batching (one task per poll).
	BatchSize int

	// BatchMetric, when set, records the number of tasks claimed per non-empty poll.
	BatchMetric string

	// ClaimDurationMetric, when set, records how long a claim query took.
	ClaimDurationMetric string

	// RateLimits caps how many activity tasks this worker starts per second, per
	// queue. Queues without an entry are unlimited. Nil disables gating.
	RateLimits map[core.Queue]RateLimit

	// TaskStuckHandler is called when an in-flight task is marked stuck.
	TaskStuckHandler func(StuckTask)

	// MaxStuckReplacements caps how many stuck tasks may free their worker slot
	// early to admit replacement work. 0 disables replacement slots.
	MaxStuckReplacements int
}

func NewWorker[Task, TaskResult any](
	b backend.Backend, tw TaskWorker[Task, TaskResult], options *WorkerOptions,
) *Worker[Task, TaskResult] {
	// If no queues given, add the default queue
	if len(options.Queues) == 0 {
		options.Queues = append(options.Queues, core.QueueDefault)
	}

	// Always include system queue
	if !slices.Contains(options.Queues, core.QueueSystem) {
		options.Queues = append(options.Queues, core.QueueSystem)
	}

	// Ensure MaxPollingInterval is at least PollingInterval
	if options.MaxPollingInterval > 0 && options.MaxPollingInterval < options.PollingInterval {
		options.MaxPollingInterval = options.PollingInterval
	}

	ready := taskReady(b)
	applyNotifyDefaults(options, ready)

	batchSize := options.BatchSize
	if batchSize < 2 {
		batchSize = 1
	}

	var m metrics.Client
	if options.BatchMetric != "" {
		m = b.Metrics()
	}

	gate := options.QueueGate
	if gate == nil {
		gate = NewQueueGate()
	}

	return &Worker[Task, TaskResult]{
		tw:             tw,
		options:        options,
		taskQueue:      newWorkQueue[Task](options.MaxParallelTasks),
		queueGate:      gate,
		batchSize:      batchSize,
		metrics:        m,
		logger:         b.Options().Logger,
		ready:          ready,
		dispatcherDone: make(chan struct{}, 1),
	}
}

func (w *Worker[Task, TaskResult]) Start(ctx context.Context) error {
	if err := w.tw.Start(ctx, w.options.Queues); err != nil {
		return fmt.Errorf("starting task worker: %w", err)
	}

	w.drainCtx, w.drainCancel = context.WithCancel(context.Background())

	w.pollersWg.Add(w.options.Pollers)

	for i := 0; i < w.options.Pollers; i++ {
		// Stagger pollers so they don't all hit the DB at the same instant.
		// Each poller offsets by i * (PollingInterval / Pollers).
		jitter := time.Duration(int64(i) * int64(w.options.PollingInterval) / int64(w.options.Pollers))
		go w.poller(ctx, jitter)
	}

	go w.dispatcher()

	return nil
}

func (w *Worker[Task, TaskResult]) WaitForCompletion() error {
	// Wait for task pollers to finish
	w.pollersWg.Wait()

	// Wait for tasks to finish
	close(w.taskQueue.tasks)

	if w.options.DrainTimeout > 0 && w.drainCancel != nil {
		timer := time.NewTimer(w.options.DrainTimeout)
		select {
		case <-w.dispatcherDone:
			timer.Stop()
		case <-timer.C:
			w.logger.Warn("shutdown drain timeout exceeded; canceling in-flight tasks",
				"drain_timeout", w.options.DrainTimeout)
			w.drainCancel()
			<-w.dispatcherDone
		}
	} else {
		<-w.dispatcherDone
	}

	if w.drainCancel != nil {
		w.drainCancel()
	}

	return nil
}

func (w *Worker[Task, TaskResult]) poller(ctx context.Context, initialJitter time.Duration) {
	defer w.pollersWg.Done()

	// Wait initial jitter to stagger pollers evenly across the interval
	if initialJitter > 0 {
		jitterTimer := time.NewTimer(initialJitter)
		select {
		case <-jitterTimer.C:
		case <-ctx.Done():
			jitterTimer.Stop()
			return
		}
	}

	currentInterval := w.options.PollingInterval
	timer := time.NewTimer(currentInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if len(w.activeQueues()) == 0 {
			// Every configured queue is paused: wait briefly without reserving
			// a slot or issuing a claim.
			if err := waitForRateLimit(ctx); err != nil {
				return
			}
			continue
		}

		// Reserve slots for the work we are about to claim. When batching is
		// enabled this may reserve several slots at once; otherwise it reserves
		// exactly one. If no slots are free, block until one becomes available.
		batch := w.batchSize
		reserved := w.taskQueue.reserveUpTo(batch)
		if reserved == 0 {
			if err := w.taskQueue.reserve(ctx); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
			}
			reserved = 1
		}

		var tasks []*Task
		var err error
		if batch > 1 {
			tasks, err = w.pollBatch(ctx, reserved)
		} else {
			var task *Task
			task, err = w.poll(ctx, w.options.PollTimeout)
			if task != nil {
				tasks = []*Task{task}
			}
		}

		if err != nil {
			w.taskQueue.releaseN(reserved)
			if errors.Is(err, context.Canceled) {
				return
			}
			w.logger.ErrorContext(ctx, "error polling task", "error", err)
			// Fall through to the backoff/wait below.
		} else if len(tasks) > 0 {
			if w.metrics != nil && w.options.BatchMetric != "" {
				w.metrics.Distribution(w.options.BatchMetric, nil, float64(len(tasks)))
			}

			// Never enqueue more tasks than we reserved slots for: each enqueued task
			// causes the dispatcher to release exactly one slot. A backend that
			// ignores the limit would otherwise over-release and block.
			if len(tasks) > reserved {
				tasks = tasks[:reserved]
			}

			added := 0
			var addErr error
			for _, t := range tasks {
				if addErr = w.taskQueue.add(ctx, t); addErr != nil {
					break
				}
				added++
			}
			// Release slots reserved for tasks we did not enqueue (fewer tasks
			// were ready, or adding failed mid-batch).
			w.taskQueue.releaseN(reserved - added)

			if addErr != nil {
				if errors.Is(addErr, context.Canceled) {
					return
				}
				w.logger.ErrorContext(ctx, "error adding task to queue", "error", addErr)
			}

			// Got work — reset to base interval and check again right away.
			currentInterval = w.options.PollingInterval
			continue
		} else {
			// Did not use the reserved slots, release them.
			w.taskQueue.releaseN(reserved)

			// Back off on empty poll if adaptive polling is enabled
			if w.options.MaxPollingInterval > 0 {
				currentInterval = w.backoff(currentInterval)
			}
		}

		// Wait before next poll attempt. A successful empty poll is shortened to
		// the moment work can actually appear; a failed poll keeps the full
		// backoff so a database outage is not hammered.
		wait := currentInterval
		if err == nil {
			wait = w.idleWakeWait(ctx, wait)
		}

		if wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-w.ready:
				// New work was signalled: poll again immediately and reset backoff.
				timer.Stop()
				currentInterval = w.options.PollingInterval
				continue
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *Worker[Task, TaskResult]) pollBatch(ctx context.Context, limit int) ([]*Task, error) {
	if limit <= 0 {
		return nil, nil
	}

	timeout := w.options.PollTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	defer w.recordClaimDuration(start)

	queues := w.activeQueues()
	if len(queues) == 0 {
		return nil, nil
	}

	tasks, err := w.tw.GetBatch(ctx, queues, limit)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		return nil, err
	}

	return tasks, nil
}

func (w *Worker[Task, TaskResult]) recordClaimDuration(start time.Time) {
	if w.metrics != nil && w.options.ClaimDurationMetric != "" {
		w.metrics.Timing(w.options.ClaimDurationMetric, nil, time.Since(start))
	}
}

func (w *Worker[Task, TaskResult]) backoff(current time.Duration) time.Duration {
	multiplier := w.options.BackoffMultiplier
	if multiplier <= 0 {
		multiplier = 2.0
	}

	next := time.Duration(float64(current) * multiplier)
	if next > w.options.MaxPollingInterval {
		next = w.options.MaxPollingInterval
	}
	return next
}

// minIdleWait is the floor for a shortened idle wait. A due time that has
// already passed (or a nearly refilled rate-limit token) must not turn the
// poller into a hot loop.
const minIdleWait = 10 * time.Millisecond

// idleWakeWait shortens an idle wait to the earliest moment work can become
// claimable: the backend's next due time (future timers, retry sleeps, expired
// leases) or a rate-limit token refill. It never lengthens the wait, so the
// adaptive backoff still decides how often an idle worker polls.
func (w *Worker[Task, TaskResult]) idleWakeWait(ctx context.Context, wait time.Duration) time.Duration {
	if wait <= 0 {
		return wait
	}

	queues := w.activeQueues()
	if len(queues) == 0 {
		return wait
	}

	now := time.Now()

	// Only consult the backend when a backoff could actually delay the work; a
	// fixed poll interval already bounds the delay and needs no extra query.
	if w.options.MaxPollingInterval > 0 {
		if due, ok := w.tw.(taskDueReporter); ok {
			if next, err := due.nextDue(ctx, queues); err == nil && !next.IsZero() {
				if d := next.Sub(now); d < wait {
					wait = d
				}
			} else if err != nil {
				w.logger.DebugContext(ctx, "could not determine next task due time", "error", err)
			}
		}
	}

	if rl, ok := w.tw.(rateLimitWaiter); ok {
		if d := rl.nextTokenWait(queues, now); d > 0 && d < wait {
			wait = d
		}
	}

	if wait < minIdleWait {
		wait = minIdleWait
	}

	return wait
}

// taskReady returns the backend's task-ready signal channel, or nil if the backend
// does not support notifications (which disables the wakeup case in the poller).
func taskReady(b backend.Backend) <-chan struct{} {
	if n, ok := b.(backend.TaskNotifier); ok {
		return n.TaskReady()
	}
	return nil
}

// defaultNotifyMaxPollingInterval caps the idle poll backoff when notifications are
// enabled. Notifications give low-latency wakeups, so a long idle interval is cheap;
// the cap is the safety net if a notification is ever missed (e.g. listener reconnect).
const defaultNotifyMaxPollingInterval = 30 * time.Second

// applyNotifyDefaults turns on adaptive polling backoff when the backend can notify,
// so workers poll frequently only after work appears and back off while idle. User
// settings are preserved: only an unset (0) interval gets the notification default —
// a negative value is an explicit opt-out and passes through.
func applyNotifyDefaults(options *WorkerOptions, ready <-chan struct{}) {
	if ready == nil {
		return
	}
	if options.MaxPollingInterval == 0 {
		options.MaxPollingInterval = defaultNotifyMaxPollingInterval
	}
	if options.MaxPollingInterval > 0 && options.MaxPollingInterval < options.PollingInterval {
		options.MaxPollingInterval = options.PollingInterval
	}
	if options.BackoffMultiplier <= 0 {
		options.BackoffMultiplier = 2.0
	}
}

func (w *Worker[Task, TaskResult]) dispatcher() {
	var wg sync.WaitGroup

	for t := range w.taskQueue.tasks {
		wg.Add(1)

		go func(t *Task) {
			defer wg.Done()

			var released atomic.Bool
			releaseSlot := func() {
				if released.CompareAndSwap(false, true) {
					w.taskQueue.release()
				}
			}
			defer releaseSlot()

			run := &taskRun{
				started: time.Now(),
				grantReplacement: func() (bool, bool) {
					return w.grantReplacementSlot(releaseSlot)
				},
			}
			defer func() {
				if run.replacementGranted.Load() {
					w.stuckReplacements.Add(-1)
				}
			}()

			// Tasks run on a context rooted at drainCtx rather than the caller's
			// context, so in-flight work can finish after the root context is
			// canceled, while still being cancellable on a drain timeout.
			if err := w.handleTask(w.drainCtx, t, run); err != nil {
				w.logger.ErrorContext(w.drainCtx, "error handling task", "error", err)
			}
		}(t)
	}

	// Wait for all pending tasks to finish
	wg.Wait()

	// Then notify anyone waiting for this that the dispatcher is done.
	w.dispatcherDone <- struct{}{}
}

func (w *Worker[Task, TaskResult]) handle(ctx context.Context, t *Task) error {
	return w.handleTask(ctx, t, nil)
}

func (w *Worker[Task, TaskResult]) handleTask(ctx context.Context, t *Task, run *taskRun) error {
	started := time.Now()
	if run != nil {
		started = run.started
	}
	baseInfo := describeTask(t)

	// Create a cancelable context for this task so we can abort processing on heartbeat failure
	taskCtx, cancelTask := context.WithCancel(ctx)
	defer cancelTask()
	if w.options.TaskTimeout > 0 {
		var cancelTimeout context.CancelFunc
		taskCtx, cancelTimeout = context.WithTimeout(taskCtx, w.options.TaskTimeout)
		defer cancelTimeout()
	}

	var stuckOnce sync.Once
	onStuck := func(reason string) {
		stuckOnce.Do(func() {
			info := baseInfo
			info.Reason = reason
			info.Duration = time.Since(started)
			if run != nil {
				granted, capped := run.tryReplaceSlot()
				info.ReplacementGranted = granted
				info.MaxReplacementsReached = capped
			}
			w.reportStuckTask(info)
		})
	}

	// Watch for task context cancellation while the task is still running so a
	// task that exceeds TaskTimeout, loses its lease, or survives DrainTimeout is
	// reported as stuck. Wait for the watcher before returning so the dispatcher
	// observes the final replacement state.
	finished := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)

		select {
		case <-finished:
			return
		case <-taskCtx.Done():
			select {
			case <-finished:
				return
			default:
			}

			var reason string
			switch {
			case errors.Is(taskCtx.Err(), context.DeadlineExceeded):
				reason = "timeout"
			case errors.Is(ctx.Err(), context.Canceled):
				reason = "drain timeout"
			default:
				reason = "lease lost"
			}
			onStuck(reason)
		}
	}()
	defer func() {
		close(finished)
		<-watchDone
	}()

	if w.options.HeartbeatInterval > 0 {
		// Start heartbeat while processing task.
		// If Extend fails we assume we might not own the task anymore and cancel processing.
		go w.heartbeatTask(taskCtx, t, cancelTask)
	}

	result, err := w.tw.Execute(taskCtx, t)
	if err != nil {
		// If execution was canceled (e.g., because heartbeat extend failed), abort without completing.
		if errors.Is(err, context.Canceled) {
			return err
		}

		return fmt.Errorf("executing task: %w", err)
	}

	return w.tw.Complete(taskCtx, result, t)
}

func (w *Worker[Task, TaskResult]) heartbeatTask(ctx context.Context, task *Task, cancel func()) {
	t := time.NewTicker(w.options.HeartbeatInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := w.tw.Extend(ctx, task); err != nil {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					w.logger.ErrorContext(ctx, "could not heartbeat task", "error", err)
				}

				// We might not own the task anymore, abort processing
				if cancel != nil {
					cancel()
				}

				return
			}
		}
	}
}

func (w *Worker[Task, TaskResult]) poll(ctx context.Context, timeout time.Duration) (*Task, error) {
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	defer w.recordClaimDuration(start)

	queues := w.activeQueues()
	if len(queues) == 0 {
		return nil, nil
	}

	task, err := w.tw.Get(ctx, queues)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}

		return nil, err
	}

	return task, nil
}

// activeQueues returns the configured queues that are not currently paused.
func (w *Worker[Task, TaskResult]) activeQueues() []core.Queue {
	if w.queueGate == nil {
		return w.options.Queues
	}
	return w.queueGate.filter(w.options.Queues)
}

// SetRateLimit updates a queue's rate limit at runtime. It reports false when
// the task worker does not support rate limits (e.g. workflow workers).
func (w *Worker[Task, TaskResult]) SetRateLimit(queue core.Queue, limit RateLimit) bool {
	c, ok := w.tw.(interface {
		SetRateLimit(core.Queue, RateLimit)
	})
	if !ok {
		return false
	}

	c.SetRateLimit(queue, limit)
	return true
}

// GetRateLimit returns the current limit for a queue, if supported and set.
func (w *Worker[Task, TaskResult]) GetRateLimit(queue core.Queue) (RateLimit, bool) {
	c, ok := w.tw.(interface {
		GetRateLimit(core.Queue) (RateLimit, bool)
	})
	if !ok {
		return RateLimit{}, false
	}

	return c.GetRateLimit(queue)
}

// ConcurrencyBudget reports the configured task-slot cap (0 = unlimited) and
// poller count, for pool-budget checks.
func (w *Worker[Task, TaskResult]) ConcurrencyBudget() (slots, pollers int) {
	return w.options.MaxParallelTasks, w.options.Pollers
}
