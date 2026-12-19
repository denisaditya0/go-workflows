// Package pollwait owns the idle decision shared by the polling loops: how long
// to wait before probing the backend again.
//
// The wait is the smallest of the rescan budget, the moment work is known to
// become claimable, and an optional extra deadline (a rate-limit token refill).
// A notification channel can end the wait early. The floor prevents a due time
// that is already past from turning a poller into a hot loop.
package pollwait

import (
	"context"
	"time"
)

// MinWait is the floor for a shortened idle wait. A due time that has already
// passed (or a nearly refilled rate-limit token) must not spin the poller.
const MinWait = 10 * time.Millisecond

// Waiter computes and performs the idle wait.
type Waiter struct {
	// Budget bounds of the caller's rescan interval. Max is the cap applied by
	// NextBudget; 0 caps everything to zero, matching the historical engine
	// behaviour for a disabled backoff (callers do not grow in that case).
	Min, Max time.Duration

	// Multiplier grows the rescan budget after an empty poll. Values <= 0 mean 2.
	Multiplier float64

	// DueCanExtend lets a known due time lengthen the wait beyond the budget.
	// Pollers use false (the budget bounds staleness); a schedule loop uses true
	// so it can sleep until the next fire.
	DueCanExtend bool

	// Ready, when non-nil, ends the wait early when work may be available.
	Ready <-chan struct{}

	// ExtraWait, when set, reports another deadline (for example the next
	// rate-limit token). Only positive durations shorten the wait.
	ExtraWait func(now time.Time) time.Duration
}

// NextBudget grows the rescan budget after an empty or failed poll. It is
// capped at Max, the same rule the workers used before the decision moved here.
func (w *Waiter) NextBudget(current time.Duration) time.Duration {
	multiplier := w.Multiplier
	if multiplier <= 0 {
		multiplier = 2.0
	}

	next := time.Duration(float64(current) * multiplier)
	if next > w.Max {
		next = w.Max
	}

	return next
}

// Wait computes the idle wait for the given budget and due hint. tighten is
// false after a failed poll, so an outage keeps the full budget instead of
// turning into a hot loop.
func (w *Waiter) Wait(budget time.Duration, tighten bool, nextDue, now time.Time) time.Duration {
	if !tighten {
		return budget
	}

	wait := budget

	// A due time only shortens unless this waiter is allowed to extend to it. The
	// historical worker gate was "backoff enabled" (Max > 0); the schedule loop
	// opts in explicitly.
	if !nextDue.IsZero() && (w.DueCanExtend || w.Max > 0) {
		if d := nextDue.Sub(now); d < wait || w.DueCanExtend {
			wait = d
		}
	}

	if w.ExtraWait != nil {
		if d := w.ExtraWait(now); d > 0 && d < wait {
			wait = d
		}
	}

	if wait < w.Min {
		wait = w.Min
	}
	if w.Max > 0 && wait > w.Max {
		wait = w.Max
	}

	return wait
}

// Await blocks until the computed wait elapses, a notification arrives, or ctx
// is done. It returns notified=true when the ready channel ended the wait, and
// alive=false when ctx ended.
func (w *Waiter) Await(ctx context.Context, timer *time.Timer, budget time.Duration, tighten bool, nextDue time.Time) (notified, alive bool) {
	wait := budget
	if tighten {
		wait = w.Wait(budget, true, nextDue, time.Now())
	}

	if wait <= 0 {
		return false, true
	}

	timer.Reset(wait)

	select {
	case <-timer.C:
		return false, true
	case <-w.Ready:
		timer.Stop()
		return true, true
	case <-ctx.Done():
		return false, false
	}
}
