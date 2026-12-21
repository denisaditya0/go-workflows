package tester

import (
	"log/slog"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

type options struct {
	TestTimeout     time.Duration
	Logger          *slog.Logger
	Converter       converter.Converter
	Propagators     []workflow.ContextPropagator
	InitialTime     time.Time
	MaxHistorySize  int64
	MaxHistoryBytes int64

	// ActivityQueueDelay simulates time spent waiting in the activity queue, so
	// ScheduleToStartTimeout can be exercised. Zero (the default) dispatches
	// immediately, which is what the tester actually does.
	ActivityQueueDelay time.Duration
}

type WorkflowTesterOption func(*options)

func WithLogger(logger *slog.Logger) WorkflowTesterOption {
	return func(o *options) {
		o.Logger = logger
	}
}

func WithConverter(converter converter.Converter) WorkflowTesterOption {
	return func(o *options) {
		o.Converter = converter
	}
}

func WithContextPropagator(prop workflow.ContextPropagator) WorkflowTesterOption {
	return func(o *options) {
		o.Propagators = append(o.Propagators, prop)
	}
}

func WithTestTimeout(timeout time.Duration) WorkflowTesterOption {
	return func(o *options) {
		o.TestTimeout = timeout
	}
}

// WithActivityQueueDelay makes the tester report activities as having waited the
// given duration in the queue. The tester dispatches activities immediately, so
// without this ScheduleToStartTimeout can never be exercised. It only affects the
// queue-wait accounting; the activity still runs immediately.
func WithActivityQueueDelay(delay time.Duration) WorkflowTesterOption {
	return func(o *options) {
		o.ActivityQueueDelay = delay
	}
}

func WithInitialTime(t time.Time) WorkflowTesterOption {
	return func(o *options) {
		o.InitialTime = t
	}
}

func WithMaxHistorySize(size int64) WorkflowTesterOption {
	return func(o *options) {
		o.MaxHistorySize = size
	}
}

// WithMaxHistoryBytes bounds the estimated serialized history size.
func WithMaxHistoryBytes(size int64) WorkflowTesterOption {
	return func(o *options) {
		o.MaxHistoryBytes = size
	}
}
