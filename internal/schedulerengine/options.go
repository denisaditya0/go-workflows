package schedulerengine

import (
	"errors"
	"time"
)

// ErrSchedulesNotSupported is returned when the backend does not implement
// backend.ScheduleStore.
var ErrSchedulesNotSupported = errors.New("backend does not support schedules")

// Options configures the schedule firing loop.
type Options struct {
	// PollInterval is how often the loop looks for due schedules. The loop still
	// runs on a fixed ticker until the due-time hint lands.
	// Defaults to 1s.
	PollInterval time.Duration

	// LeaseDuration is how long a claimed schedule is reserved before another
	// process may retry it. It should comfortably exceed the time needed to
	// create one workflow instance. Defaults to 30s.
	LeaseDuration time.Duration

	// BatchSize is the maximum number of due schedules claimed per poll.
	// Defaults to 50.
	BatchSize int
}

// DefaultOptions are the default loop options.
var DefaultOptions = Options{
	PollInterval:  time.Second,
	LeaseDuration: 30 * time.Second,
	BatchSize:     50,
}

func (o *Options) applyDefaults() {
	if o.PollInterval <= 0 {
		o.PollInterval = DefaultOptions.PollInterval
	}
	if o.LeaseDuration <= 0 {
		o.LeaseDuration = DefaultOptions.LeaseDuration
	}
	if o.BatchSize <= 0 {
		o.BatchSize = DefaultOptions.BatchSize
	}
}
