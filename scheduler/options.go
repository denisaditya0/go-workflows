package scheduler

import (
	"errors"
	"time"

	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
)

// MaxScheduleIDLength matches the schedules.id column width.
const MaxScheduleIDLength = core.MaxScheduleIDLength

// ErrSchedulesNotSupported is returned when the backend does not implement
// backend.ScheduleStore.
var ErrSchedulesNotSupported = errors.New("backend does not support schedules")

// Options configures the scheduler runtime.
type Options struct {
	// PollInterval is how often the scheduler looks for due schedules.
	// Defaults to 1s.
	PollInterval time.Duration

	// LeaseDuration is how long a claimed schedule is reserved before another
	// process may retry it. It should comfortably exceed the time needed to
	// create one workflow instance. Defaults to 30s.
	LeaseDuration time.Duration

	// BatchSize is the maximum number of due schedules claimed per poll.
	// Defaults to 50.
	BatchSize int

	// ClientOptions are applied to the scheduler's internal client. Use
	// client.WithMiddleware to make scheduled instance creation visible to the
	// same instrumentation used for other launches.
	ClientOptions []client.Option
}

// DefaultOptions are the default scheduler runtime options.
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
