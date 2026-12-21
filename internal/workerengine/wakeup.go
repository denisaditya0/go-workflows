package workerengine

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/pollwait"
)

// This file owns the worker's view of the idle decision. The rule itself lives
// in internal/pollwait so the schedule loop and any other poller share one
// implementation; see docs/design-wakeup.md for the model.
//
// The wait is the smallest of the rescan budget, the claim's next due time and a
// rate-limit token refill, floored at pollwait.MinWait. A notification can end
// it early.

// taskClaimer is implemented by task workers whose backend can return the next
// due time with the claim (engine.TaskClaim). It is optional: workers without
// it fall back to the plain claim and the rescan budget.
type taskClaimer[Task any] interface {
	claim(ctx context.Context, queues []core.Queue, limit int) (tasks []*Task, nextDue time.Time, err error)
}

// rateLimitWaiter is implemented by task workers that gate claims with a local
// token bucket. The poller waits for the next token instead of backing off past
// it, so a low-rate queue is not reduced to one poll per rescan interval.
type rateLimitWaiter interface {
	nextTokenWait(queues []core.Queue, now time.Time) time.Duration
}

// idleWaiter builds (once) the shared waiter from this worker's options and task
// worker. It is lazy so tests can construct a Worker literal and still exercise
// the waits.
func (w *Worker[Task, TaskResult]) idleWaiter() *pollwait.Waiter {
	if w.waiter == nil {
		w.waiter = &pollwait.Waiter{
			Min:        pollwait.MinWait,
			Max:        w.options.MaxPollingInterval,
			Multiplier: w.options.BackoffMultiplier,
			Ready:      w.ready,
			ExtraWait: func(now time.Time) time.Duration {
				rl, ok := w.tw.(rateLimitWaiter)
				if !ok {
					return 0
				}

				return rl.nextTokenWait(w.activeQueues(), now)
			},
		}
	}

	return w.waiter
}

// nextRescanBudget grows the idle rescan interval after an empty poll.
func (w *Worker[Task, TaskResult]) nextRescanBudget(current time.Duration) time.Duration {
	return w.idleWaiter().NextBudget(current)
}

// idleDeadline shortens budget to the earliest moment work can become
// claimable: the claim's next due time or a rate-limit token refill.
func (w *Worker[Task, TaskResult]) idleDeadline(budget time.Duration, nextDue time.Time) time.Duration {
	return w.idleWaiter().Wait(budget, true, nextDue, time.Now())
}

// awaitIdle blocks until the poller should probe again, a task notification
// arrives, or ctx is done. It is the only place the poller waits.
func (w *Worker[Task, TaskResult]) awaitIdle(
	ctx context.Context,
	timer *time.Timer,
	budget time.Duration,
	tighten bool,
	nextDue time.Time,
) (notified, alive bool) {
	return w.idleWaiter().Await(ctx, timer, budget, tighten, nextDue)
}
