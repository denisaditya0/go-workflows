package workerengine

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/core"
)

// This file owns the worker's single idle decision: when should the poller ask
// the backend for work again?
//
// Four sources answer parts of that question and used to be implemented
// separately: task notifications (ready now), the backend's next due time
// (ready at), local rate-limit token refills (ready at), and the adaptive
// rescan interval (we know nothing). They meet here, in one place, with one
// rule:
//
//	sleep = min(rescan budget, due deadline, token deadline), floored at minIdleWait
//	wake  = notification || sleep elapsed
//
// Notifications and deadlines can only shorten the wait; the rescan budget is
// the maximum staleness accepted when nothing is known, and a failed poll never
// shortens it. See docs/design-wakeup.md for the design and the comparison with
// Temporal/Cadence, River, Oban and Asynq.

// taskClaimer is implemented by task workers whose backend can return the next
// due time with the claim (backend.TaskClaim). It is optional: workers without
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

// minIdleWait is the floor for a shortened idle wait. A due time that has
// already passed (or a nearly refilled rate-limit token) must not turn the
// poller into a hot loop.
const minIdleWait = 10 * time.Millisecond

// nextRescanBudget grows the idle rescan interval after an empty poll.
func (w *Worker[Task, TaskResult]) nextRescanBudget(current time.Duration) time.Duration {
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

// idleDeadline shortens budget to the earliest moment work can become
// claimable: the claim's next due time (the backend's next task) or a rate-limit
// token refill. It never lengthens the budget, so the rescan interval still
// decides how often an idle worker polls.
func (w *Worker[Task, TaskResult]) idleDeadline(budget time.Duration, nextDue time.Time) time.Duration {
	if budget <= 0 {
		return budget
	}

	queues := w.activeQueues()
	if len(queues) == 0 {
		return budget
	}

	now := time.Now()
	wait := budget

	// A due time only helps when a rescan interval could actually delay it; a
	// fixed poll interval already bounds the delay.
	if w.options.MaxPollingInterval > 0 && !nextDue.IsZero() {
		if d := nextDue.Sub(now); d < wait {
			wait = d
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

// awaitIdle blocks until the poller should probe again, a task notification
// arrives, or ctx is done. It is the only place the poller waits.
//
// nextDue is the hint returned by the last claim. tighten asks for known
// deadlines to be considered; it is false after a failed poll, so a database
// outage keeps the full budget instead of turning into a hot loop. It returns
// notified=true when a notification woke the poller early (the caller resets its
// rescan budget) and alive=false when ctx ended.
func (w *Worker[Task, TaskResult]) awaitIdle(
	ctx context.Context,
	timer *time.Timer,
	budget time.Duration,
	tighten bool,
	nextDue time.Time,
) (notified, alive bool) {
	wait := budget
	if tighten {
		wait = w.idleDeadline(wait, nextDue)
	}

	if wait <= 0 {
		return false, true
	}

	timer.Reset(wait)

	select {
	case <-timer.C:
		return false, true
	case <-w.ready:
		// New work was signalled: poll again immediately.
		timer.Stop()
		return true, true
	case <-ctx.Done():
		return false, false
	}
}
