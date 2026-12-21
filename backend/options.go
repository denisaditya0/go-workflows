package backend

import (
	"log/slog"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	mi "github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/propagation"
)

type Options struct {
	Logger *slog.Logger

	Metrics metrics.Client

	// Converter is the converter to use for serializing and deserializing inputs and results. If not explicitly set
	// converter.DefaultConverter is used.
	Converter converter.Converter

	// ContextPropagators is a list of context propagators to use for passing context into workflows and activities.
	ContextPropagators []propagation.ContextPropagator

	StickyTimeout time.Duration

	// QueryTimeout bounds any database operation whose caller context has no
	// deadline. Without it, a stalled database can pin every pooled connection
	// indefinitely; see DefaultQueryTimeout. 0 disables the bound.
	QueryTimeout time.Duration

	// WorkflowLockTimeout determines how long a workflow task can be locked for. If the workflow task is not completed
	// by that timeframe, it's considered abandoned and another worker might pick it up.
	//
	// For long running workflow tasks, combine this with heartbearts.
	WorkflowLockTimeout time.Duration

	// ActivityLockTimeout determines how long an activity task can be locked for. If the activity task is not completed
	// by that timeframe, it's considered abandoned and another worker might pick it up
	ActivityLockTimeout time.Duration

	// RemoveContinuedAsNewInstances determines whether instances that were completed using ContinueAsNew should be
	// removed immediately, including their history. If set to false, the instance will be removed after the configured
	// retention period or never.
	RemoveContinuedAsNewInstances bool

	// MaxHistorySize is the maximum number of history events a workflow may
	// accumulate. When a task would push the replayed history past this count the
	// workflow is failed, bounding unbounded growth. This is an event count, not a
	// byte size; see MaxPayloadSize and MaxHistoryBytes.
	MaxHistorySize int64

	// MaxHistoryBytes, when > 0, bounds the estimated serialized size of a
	// workflow's history. Exceeding it fails the workflow. 0 disables the check.
	MaxHistoryBytes int64

	// MaxPayloadSize, when > 0, bounds the serialized size in bytes of any single
	// payload written by the engine (workflow/activity inputs, results, signals,
	// sub-workflow inputs). Payloads over the limit are rejected at conversion time
	// and when decoded. Defaults to 1 MiB; 0 disables the check entirely (both
	// write and read). This is applied when the backend is constructed; see
	// Options.Finalize.
	//
	// Upgrading from a version that had no default: if existing stored payloads
	// exceed 1 MiB, raise this limit (or set 0) before deploying, or decoding
	// them will fail.
	MaxPayloadSize int64

	// MaxPendingSignalsPerInstance bounds how many signal events may be pending
	// (not yet processed by a workflow task) for one execution. Further signals
	// fail with backend.ErrTooManyPendingSignals instead of growing memory and
	// task size without limit. Defaults to 10_000; <= 0 disables the check.
	MaxPendingSignalsPerInstance int64

	// MaxPendingSignalBytes bounds the total serialized attribute size of the
	// pending signals for one execution. Further signals fail with
	// backend.ErrTooManyPendingSignals. Defaults to 32 MiB; <= 0 disables it.
	MaxPendingSignalBytes int64

	// MaxPendingEventsPerTask bounds how many pending events one workflow task
	// carries per instance. Visible events over the limit stay pending and are
	// delivered by the next task, so a burst of signals cannot produce a single
	// unbounded task. Defaults to 1_000; <= 0 disables the limit.
	MaxPendingEventsPerTask int64

	// converterWrapped guards against wrapping the converter more than once when
	// Finalize is called by multiple constructors.
	converterWrapped bool

	// MaxWorkflowTaskAttempts bounds how many consecutive times a workflow task may
	// fail to execute before the instance is quarantined (failed with the last error)
	// instead of being retried indefinitely. Defaults to 10; 0 disables quarantining.
	//
	// Only backends that implement backend.WorkflowTaskFailureRecorder honor this.
	MaxWorkflowTaskAttempts int

	// RetentionPeriod, when non-zero, deletes terminal workflow instances (finished,
	// canceled, or continued-as-new) and their history/attributes once they have been
	// terminal for longer than this. 0 (the default) disables automatic cleanup.
	RetentionPeriod time.Duration

	// RetentionCleanInterval is how often the retention cleaner runs. 0 uses a
	// one-hour default when RetentionPeriod is set.
	RetentionCleanInterval time.Duration

	// MigrationTimeout bounds schema preparation and startup migrations.
	// Defaults to DefaultMigrationTimeout. <= 0 also uses the default; there is no
	// "unbounded" mode, because a migration that hangs would block startup
	// forever.
	MigrationTimeout time.Duration

	// TaskNotifications, when true, lets the backend signal workers when new work may
	// be available (Postgres: LISTEN/NOTIFY) so they can poll immediately instead of
	// waiting for the next poll interval. Polling remains the fallback. Off by default.
	TaskNotifications bool

	// WorkerName allows setting a custom worker name. If not set, backends will generate a default name.
	WorkerName string
}

// DefaultQueryTimeout bounds database operations that arrive without a caller
// deadline. It prevents a DB stall from holding pooled connections forever.
const DefaultQueryTimeout = 30 * time.Second

// DefaultMigrationTimeout bounds schema preparation and startup migrations.
const DefaultMigrationTimeout = 5 * time.Minute

var DefaultOptions Options = Options{
	StickyTimeout:       30 * time.Second,
	QueryTimeout:        DefaultQueryTimeout,
	WorkflowLockTimeout: time.Minute,
	ActivityLockTimeout: time.Minute * 2,

	Logger:    slog.Default(),
	Metrics:   mi.NewNoopMetricsClient(),
	Converter: converter.DefaultConverter,

	RemoveContinuedAsNewInstances: false,

	MaxHistorySize: 10_000,

	// Bound the estimated serialized history size. Count-only limits still allow a
	// few huge payloads to pin unbounded memory; 0 disables this check.
	MaxHistoryBytes: 64 << 20, // 64 MiB

	// Bound single payloads so a runaway producer cannot exhaust storage or
	// memory. 0 (opt-out via WithMaxPayloadSize(0)) disables the check.
	MaxPayloadSize: 1 << 20, // 1 MiB

	MigrationTimeout: DefaultMigrationTimeout,

	// Bound what one execution's unprocessed signals can accumulate, and how
	// much of it a single task may carry.
	MaxPendingSignalsPerInstance: 10_000,
	MaxPendingSignalBytes:        32 << 20, // 32 MiB
	MaxPendingEventsPerTask:      1_000,

	MaxWorkflowTaskAttempts: 10,
}

type BackendOption func(*Options)

// WithStickyTimeout sets the sticky timeout duration for workflow executions.
// This determines how long a worker will hold onto a workflow execution context
// before releasing it back to the task queue.
func WithStickyTimeout(timeout time.Duration) BackendOption {
	return func(o *Options) {
		o.StickyTimeout = timeout
	}
}

// WithQueryTimeout bounds database operations whose caller context has no
// deadline. Defaults to DefaultQueryTimeout (30s); pass 0 to restore the old
// unbounded behavior. Caller-supplied deadlines are always preserved.
func WithQueryTimeout(timeout time.Duration) BackendOption {
	return func(o *Options) {
		o.QueryTimeout = timeout
	}
}

// WithLogger sets a custom logger for the backend.
// If not set, slog.Default() will be used.
func WithLogger(logger *slog.Logger) BackendOption {
	return func(o *Options) {
		o.Logger = logger
	}
}

// WithMetrics sets a custom metrics client for collecting workflow execution metrics.
// Nil keeps the no-op client, so callers can pass a conditional client safely.
func WithMetrics(client metrics.Client) BackendOption {
	return func(o *Options) {
		if client == nil {
			o.Metrics = mi.NewNoopMetricsClient()
			return
		}

		o.Metrics = client
	}
}

// WithConverter sets a custom converter for serializing and deserializing workflow inputs and results.
// If not explicitly set, converter.DefaultConverter is used.
func WithConverter(converter converter.Converter) BackendOption {
	return func(o *Options) {
		o.Converter = converter
		o.converterWrapped = false
	}
}

// WithContextPropagator adds a context propagator for passing context into workflows and activities.
// Multiple propagators can be added by calling this function multiple times.
func WithContextPropagator(prop propagation.ContextPropagator) BackendOption {
	return func(o *Options) {
		o.ContextPropagators = append(o.ContextPropagators, prop)
	}
}

// WithRemoveContinuedAsNewInstances enables immediate removal of workflow instances
// that completed using ContinueAsNew, including their history.
// If not set, instances will be removed after the configured retention period or never.
func WithRemoveContinuedAsNewInstances() BackendOption {
	return func(o *Options) {
		o.RemoveContinuedAsNewInstances = true
	}
}

// WithMaxHistorySize sets the maximum number of history events a workflow may
// accumulate. When a task would push the history past this count the workflow is
// failed, preventing unbounded growth.
func WithMaxHistorySize(size int64) BackendOption {
	return func(o *Options) {
		o.MaxHistorySize = size
	}
}

// WithMaxHistoryBytes bounds the estimated serialized size of a workflow's history.
func WithMaxHistoryBytes(size int64) BackendOption {
	return func(o *Options) {
		o.MaxHistoryBytes = size
	}
}

// WithMaxWorkflowTaskAttempts enables quarantining of workflows whose tasks keep
// failing to execute. After attempts consecutive failures the instance is failed
// with the last error and stops being scheduled, instead of being retried forever.
// 0 (the default) disables quarantining.
func WithMaxWorkflowTaskAttempts(attempts int) BackendOption {
	return func(o *Options) {
		o.MaxWorkflowTaskAttempts = attempts
	}
}

// WithRetentionPeriod enables automatic deletion of terminal workflow instances
// (and their history/attributes) once they have been terminal for longer than period.
// 0 (the default) disables automatic cleanup.
func WithRetentionPeriod(period time.Duration) BackendOption {
	return func(o *Options) {
		o.RetentionPeriod = period
	}
}

// WithRetentionCleanInterval sets how often the retention cleaner runs. 0 uses a
// one-hour default. It has no effect unless RetentionPeriod is set.
func WithRetentionCleanInterval(interval time.Duration) BackendOption {
	return func(o *Options) {
		o.RetentionCleanInterval = interval
	}
}

// WithTaskNotifications enables backend task-ready notifications (Postgres
// LISTEN/NOTIFY) so opt-in workers can poll immediately when new work arrives.
// Polling remains the fallback. Off by default.
func WithTaskNotifications() BackendOption {
	return func(o *Options) {
		o.TaskNotifications = true
	}
}

// WithWorkerName sets a custom name for this worker instance.
// If not set, backends will generate a default name based on hostname and process ID.
func WithWorkerName(workerName string) BackendOption {
	return func(o *Options) {
		o.WorkerName = workerName
	}
}

// WithWorkflowLockTimeout sets the timeout for workflow task locks. If a workflow task is not completed
// within this timeframe, it's considered abandoned and another worker might pick it up.
func WithWorkflowLockTimeout(timeout time.Duration) BackendOption {
	return func(o *Options) {
		o.WorkflowLockTimeout = timeout
	}
}

// WithActivityLockTimeout sets the timeout for activity task locks. If an activity task is not completed
// within this timeframe, it's considered abandoned and another worker might pick it up.
func WithActivityLockTimeout(timeout time.Duration) BackendOption {
	return func(o *Options) {
		o.ActivityLockTimeout = timeout
	}
}

// WithMaxPayloadSize bounds the serialized size in bytes of any single payload
// written by the engine (inputs, results, signals). A payload over the limit is
// rejected at conversion time and when decoded with converter.ErrPayloadTooLarge.
// Defaults to 1 MiB; 0 disables the check entirely. The limit is applied when
// the backend is constructed.
func WithMaxPayloadSize(size int64) BackendOption {
	return func(o *Options) {
		o.MaxPayloadSize = size
		o.converterWrapped = false
	}
}

// WithMaxPendingSignalsPerInstance bounds the pending signals one execution may
// accumulate. <= 0 disables the check.
func WithMaxPendingSignalsPerInstance(limit int64) BackendOption {
	return func(o *Options) {
		o.MaxPendingSignalsPerInstance = limit
	}
}

// WithMaxPendingSignalBytes bounds the total size of one execution's pending
// signal attributes. <= 0 disables the check.
func WithMaxPendingSignalBytes(limit int64) BackendOption {
	return func(o *Options) {
		o.MaxPendingSignalBytes = limit
	}
}

// WithMaxPendingEventsPerTask bounds how many pending events a single workflow
// task carries per instance. <= 0 disables the limit.
func WithMaxPendingEventsPerTask(limit int64) BackendOption {
	return func(o *Options) {
		o.MaxPendingEventsPerTask = limit
	}
}

// WithMigrationTimeout bounds schema preparation and startup migrations.
// Values <= 0 restore the default (DefaultMigrationTimeout).
func WithMigrationTimeout(timeout time.Duration) BackendOption {
	return func(o *Options) {
		o.MigrationTimeout = timeout
	}
}

// Finalize applies derived defaults that depend on the final combination of
// options, such as wrapping the converter with the payload-size limit. It is
// idempotent and safe to call from multiple backend constructors.
func (o *Options) Finalize() {
	if o.MaxPayloadSize > 0 && !o.converterWrapped {
		o.Converter = converter.WithMaxSize(o.Converter, o.MaxPayloadSize)
		o.converterWrapped = true
	}
}

func ApplyOptions(opts ...BackendOption) *Options {
	options := DefaultOptions

	for _, opt := range opts {
		opt(&options)
	}

	if options.Logger == nil {
		options.Logger = slog.Default()
	}

	options.Finalize()

	return &options
}
