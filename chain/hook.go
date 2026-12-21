package chain

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/client"
	retrybackoff "github.com/denisaditya0/go-workflows/v2/internal/backoff"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

const (
	defaultWorkers   = 4
	defaultQueueSize = 1024
	defaultRetryBase = 2 * time.Second
	defaultRetryMax  = 5 * time.Minute
)

// instanceCreator is the slice of client.Client the hook needs. It is an
// interface so tests can supply a fake.
type instanceCreator interface {
	CreateWorkflowInstanceWithInputs(
		ctx context.Context, options client.WorkflowInstanceOptions, workflowName string, inputs []payload.Payload,
	) (*workflow.Instance, error)
}

// Option configures a Hook.
type Option func(*Hook)

// WithClientOptions applies options to the hook's internal client. Use
// client.WithMiddleware to make chained instance creation visible to the same
// instrumentation used for other launches.
func WithClientOptions(options ...client.Option) Option {
	return func(h *Hook) {
		h.clientOptions = append(h.clientOptions, options...)
	}
}

// WithRetry configures the exponential backoff used when starting a target
// fails. The default is 2s doubling, capped at 5m.
func WithRetry(base, maxBackoff time.Duration) Option {
	return func(h *Hook) {
		if base > 0 {
			h.retryBase = base
		}
		if maxBackoff > 0 {
			h.retryMax = maxBackoff
		}
	}
}

// WithWorkers sets how many hand-offs are started concurrently. Defaults to 4.
func WithWorkers(n int) Option {
	return func(h *Hook) {
		if n > 0 {
			h.workers = n
		}
	}
}

// WithQueueSize bounds the number of hand-offs waiting to be processed. When the
// queue is full the hook applies backpressure (waits for a worker to free space)
// rather than dropping the hand-off; it stops waiting when the event's context
// ends. Defaults to 1024.
func WithQueueSize(n int) Option {
	return func(h *Hook) {
		if n > 0 {
			h.queueSize = n
		}
	}
}

type job struct {
	rule     *rule
	sourceID string
}

// Hook starts a chain's target when a matching source event is observed.
//
// It implements middleware.Hook and also io.Closer. Close stops accepting new
// hand-offs, aborts retries in flight, and waits for workers to exit. The worker
// calls Close for hooks that implement io.Closer when WaitForCompletion runs.
type Hook struct {
	rules         *Rules
	create        instanceCreator
	clientOptions []client.Option
	logger        *slog.Logger

	retryBase time.Duration
	retryMax  time.Duration
	workers   int
	queueSize int

	jobs chan job
	done chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    atomic.Bool
}

var _ middleware.Hook = (*Hook)(nil)

// NewHook creates a hook backed by backend and starts its workers. Call Close
// when the hook is no longer needed; if the hook is attached to a worker, the
// worker does that during WaitForCompletion.
func NewHook(b backend.Backend, rules *Rules, opts ...Option) *Hook {
	h := newHook(rules)

	h.logger = b.Options().Logger
	if h.logger == nil {
		h.logger = slog.Default()
	}

	for _, opt := range opts {
		opt(h)
	}

	// Create the queue after options are applied so WithQueueSize takes effect.
	// newHook also creates one for internal callers; discard it.
	h.jobs = make(chan job, h.queueSize)

	if h.create == nil {
		h.create = client.New(b, h.clientOptions...)
	}

	h.start()
	return h
}

// newHook initializes a hook without starting it. Call start afterwards.
func newHook(rules *Rules) *Hook {
	h := &Hook{
		rules:     rules,
		logger:    slog.Default(),
		retryBase: defaultRetryBase,
		retryMax:  defaultRetryMax,
		workers:   defaultWorkers,
		queueSize: defaultQueueSize,
		done:      make(chan struct{}),
	}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	h.jobs = make(chan job, h.queueSize)
	return h
}

func (h *Hook) start() {
	for i := 0; i < h.workers; i++ {
		h.wg.Add(1)
		go h.worker()
	}
}

// WorkflowEvent implements middleware.Hook. It returns quickly: matching rules
// are queued and processed asynchronously. A full queue applies backpressure
// (the task's hook dispatch waits for a worker to free space) instead of
// silently dropping the hand-off; it gives up only when the event context ends.
func (h *Hook) WorkflowEvent(ctx context.Context, ev *middleware.Event) {
	if h.closed.Load() || ev == nil || ev.History == nil || ev.Instance == nil {
		return
	}

	trigger, ok := triggerFor(ev.History)
	if !ok {
		return
	}

	matched := h.rules.match(ev.WorkflowName, trigger)
	if len(matched) == 0 {
		return
	}

	for _, rl := range matched {
		select {
		case h.jobs <- job{rule: rl, sourceID: ev.Instance.InstanceID}:
		case <-h.done:
			return
		case <-ctx.Done():
			h.logger.Warn("chain: hand-off queue stayed full; giving up",
				"chain", rl.id, "source", ev.WorkflowName,
				"source_instance", ev.Instance.InstanceID, "error", ctx.Err())
			return
		}
	}
}

// Close stops accepting hand-offs, attempts every hand-off already queued once,
// then aborts retries and waits for workers. Queued work is no longer dropped:
// during shutdown each pending job gets one attempt (without the retry loop) so a
// fast backend still delivers it.
func (h *Hook) Close() error {
	h.closeOnce.Do(func() {
		h.closed.Store(true)
		close(h.done)
		h.cancel()
	})
	h.wg.Wait()

	// Producers that raced with closed may have enqueued after the workers chose
	// done; drain those synchronously, one attempt each.
	for {
		select {
		case j := <-h.jobs:
			h.runOnce(j)
		default:
			h.cancel()
			return nil
		}
	}
}

func (h *Hook) worker() {
	defer h.wg.Done()
	for {
		select {
		case j := <-h.jobs:
			h.run(j)
		case <-h.done:
			for {
				select {
				case j := <-h.jobs:
					h.runOnce(j)
				default:
					return
				}
			}
		}
	}
}

// runOnce attempts one hand-off without the retry loop; used while closing. The
// hook context is already canceled at that point, so the attempt uses a detached
// context with the same values.
func (h *Hook) runOnce(j job) {
	ctx := context.WithoutCancel(h.ctx)
	rl := j.rule
	_, err := h.create.CreateWorkflowInstanceWithInputs(ctx, client.WorkflowInstanceOptions{
		Queue:      rl.queue,
		InstanceID: InstanceID(rl.id, j.sourceID),
	}, rl.target, rl.inputs)
	if err != nil && !errors.Is(err, backend.ErrInstanceAlreadyExists) {
		h.logger.Warn("chain: could not start target while closing",
			"chain", rl.id, "target", rl.target,
			"source_instance", j.sourceID, "error", err)
	}
}

func (h *Hook) run(j job) {
	rl := j.rule
	instanceID := InstanceID(rl.id, j.sourceID)

	policy := retrybackoff.Policy{Initial: h.retryBase, Max: h.retryMax}
	delay := policy.Start()
	var lastErr error

	for attempt := 1; attempt <= rl.maxAttempts; attempt++ {
		_, err := h.create.CreateWorkflowInstanceWithInputs(h.ctx, client.WorkflowInstanceOptions{
			Queue:      rl.queue,
			InstanceID: instanceID,
		}, rl.target, rl.inputs)
		if err == nil || errors.Is(err, backend.ErrInstanceAlreadyExists) {
			return
		}
		lastErr = err

		if attempt == rl.maxAttempts {
			break
		}

		h.logger.Warn("chain: could not start target; retrying",
			"chain", rl.id, "target", rl.target,
			"source_instance", j.sourceID, "attempt", attempt, "error", err)

		timer := time.NewTimer(delay)
		select {
		case <-h.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		delay = policy.Next(delay)
	}

	h.logger.Error("chain: giving up on starting target",
		"chain", rl.id, "target", rl.target,
		"source_instance", j.sourceID, "attempts", rl.maxAttempts, "error", lastErr)
}

func triggerFor(ev *history.Event) (Trigger, bool) {
	if ev == nil {
		return 0, false
	}

	switch ev.Type {
	case history.EventType_WorkflowExecutionFinished:
		attrs, ok := ev.Attributes.(*history.ExecutionCompletedAttributes)
		if !ok {
			return 0, false
		}
		if attrs.Error != nil {
			return TriggerFailed, true
		}
		return TriggerCompleted, true

	case history.EventType_WorkflowExecutionCanceled:
		return TriggerCanceled, true
	}

	return 0, false
}
