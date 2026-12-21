// Package schedule holds the cron/interval trigger math shared by the
// control-plane schedule management and the scheduler engine: parsing and
// validating expressions, computing the first and next run, and fast-forwarding
// missed occurrences. It has no I/O and no loop of its own.
package schedule

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
)

// Trigger is the scheduling part of a schedule definition.
type Trigger struct {
	// Cron is a 5/6-field expression or an @macro. Mutually exclusive with Interval.
	Cron string

	// Interval is a fixed delay between fires. Mutually exclusive with Cron.
	Interval time.Duration

	// TimeZone is the IANA location evaluated for Cron; empty means UTC.
	TimeZone string

	// StartAt, when set, prevents firing before this time.
	StartAt *time.Time
}

// Resolver computes run times and caches parsed expressions and locations.
// Create one per scheduler or schedule client; both are safe for concurrent use.
type Resolver struct {
	mu    sync.Mutex
	crons map[string]*cronSchedule
	locs  map[string]*time.Location
}

// NewResolver returns an empty resolver.
func NewResolver() *Resolver {
	return &Resolver{
		crons: make(map[string]*cronSchedule),
		locs:  make(map[string]*time.Location),
	}
}

// ValidateCron parses expr and reports whether it is a supported expression.
func (r *Resolver) ValidateCron(expr string) error {
	_, err := r.cron(expr)
	return err
}

// ValidateTimeZone reports whether tz names a loadable IANA location.
func (r *Resolver) ValidateTimeZone(tz string) error {
	_, err := r.location(tz)
	return err
}

// FirstRun computes the first fire time for a new schedule.
func (r *Resolver) FirstRun(t Trigger, now time.Time) (time.Time, error) {
	if t.Interval > 0 {
		if t.StartAt != nil {
			return t.StartAt.UTC(), nil
		}
		return now.Add(t.Interval).UTC(), nil
	}

	cron, err := r.cron(t.Cron)
	if err != nil {
		return time.Time{}, err
	}

	loc, err := r.location(t.TimeZone)
	if err != nil {
		return time.Time{}, err
	}

	base := now
	if t.StartAt != nil && t.StartAt.After(now) {
		// Step back one second so an explicit StartAt that lands exactly on a
		// matching boundary is included.
		base = t.StartAt.Add(-time.Second)
	}

	next := cron.next(base.In(loc))
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q has no occurrence within %d years", t.Cron, maxSearchYears)
	}
	return next.UTC(), nil
}

// NextRun computes the next fire time after fireTime, honouring the catch-up
// policy relative to now.
func (r *Resolver) NextRun(t Trigger, fireTime, now time.Time, catchup backend.ScheduleCatchupPolicy) (time.Time, error) {
	if t.Interval > 0 {
		next := fireTime.Add(t.Interval)
		if catchup == backend.ScheduleCatchupNone && !next.After(now) {
			next = fastForward(next, now, t.Interval)
		}
		return next.UTC(), nil
	}

	cron, err := r.cron(t.Cron)
	if err != nil {
		return time.Time{}, err
	}

	loc, err := r.location(t.TimeZone)
	if err != nil {
		return time.Time{}, err
	}

	// With no catch-up the schedule resumes at the first occurrence after now, so
	// step from now instead of walking every missed occurrence (a seconds-granular
	// cron from the distant past would otherwise iterate ~10^9 times).
	base := fireTime
	if catchup == backend.ScheduleCatchupNone && !fireTime.After(now) {
		base = now
	}

	next := cron.next(base.In(loc))
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q has no occurrence within %d years", t.Cron, maxSearchYears)
	}

	return next.UTC(), nil
}

// fastForward advances next by whole intervals until it is strictly after now.
// It computes the number of skipped occurrences arithmetically, so a fire time
// far in the past with a tiny interval cannot spin the caller.
func fastForward(next, now time.Time, interval time.Duration) time.Time {
	if interval <= 0 {
		return now
	}

	// now.Sub saturates at the duration range, so the quotient is bounded.
	skip := now.Sub(next)/interval + 1
	if skip > 0 && skip <= time.Duration(math.MaxInt64)/interval {
		if advanced := next.Add(skip * interval); advanced.After(now) {
			return advanced
		}
	}

	// The gap saturated (or the multiplication would overflow): resume from now.
	return now.Add(interval)
}

// maxCronCacheEntries bounds the parsed-cron and timezone caches. Schedule specs
// are user input, so without a bound a long-lived scheduler could accumulate one
// entry per distinct expression/timezone forever. Entries are cheap to rebuild,
// so the whole map is dropped when it fills.
const maxCronCacheEntries = 256

func (r *Resolver) cron(expr string) (*cronSchedule, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if c, ok := r.crons[expr]; ok {
		return c, nil
	}

	c, err := parseCron(expr)
	if err != nil {
		return nil, err
	}

	if len(r.crons) >= maxCronCacheEntries {
		clear(r.crons)
	}
	r.crons[expr] = c
	return c, nil
}

func (r *Resolver) location(tz string) (*time.Location, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if loc, ok := r.locs[tz]; ok {
		return loc, nil
	}

	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, err
	}

	if len(r.locs) >= maxCronCacheEntries {
		clear(r.locs)
	}
	r.locs[tz] = loc

	return loc, nil
}
