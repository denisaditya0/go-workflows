// Package schedulerengine is the schedule firing loop: it claims due schedules
// through backend.ScheduleStore, starts the workflow instance for each fire and
// advances the schedule with a compare-and-set. It is a sibling of
// internal/workerengine, not a control-plane client: definitions are managed
// through client.Schedules().
//
// The engine does not create instances itself. A Starter, supplied by the worker
// (or by a test), owns that call, so the loop has no dependency on the client and
// scheduled launches inherit whatever middleware and configuration the caller
// wired.
package schedulerengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/pollwait"
	sched "github.com/denisaditya0/go-workflows/v2/internal/schedule"
)

// StartRequest is one scheduled launch: create this instance on this queue.
type StartRequest struct {
	InstanceID   string
	Queue        core.Queue
	WorkflowName string
	Inputs       []payload.Payload
}

// Starter starts the workflow instance for one fire and returns its IDs. A
// backend.ErrInstanceAlreadyExists error is treated as a completed fire (the
// deterministic instance ID makes a retry idempotent).
type Starter func(ctx context.Context, req StartRequest) (instanceID, executionID string, err error)

// Engine owns the schedule firing loop.
type Engine struct {
	backend backend.Backend
	store   backend.ScheduleStore
	starter Starter

	options  Options
	logger   *slog.Logger
	clock    clock.Clock
	resolver *sched.Resolver
	waiter   *pollwait.Waiter

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// New creates a firing loop for backend. It returns ErrSchedulesNotSupported if
// the backend does not implement backend.ScheduleStore, and requires a Starter.
func New(b backend.Backend, starter Starter, options *Options) (*Engine, error) {
	store, ok := b.(backend.ScheduleStore)
	if !ok {
		return nil, ErrSchedulesNotSupported
	}
	if starter == nil {
		return nil, errors.New("schedulerengine: nil starter")
	}

	opts := DefaultOptions
	if options != nil {
		opts = *options
	}
	opts.applyDefaults()

	logger := b.Options().Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Engine{
		backend:  b,
		store:    store,
		starter:  starter,
		options:  opts,
		logger:   logger,
		clock:    clock.New(),
		resolver: sched.NewResolver(),
		waiter: &pollwait.Waiter{
			Min:          pollwait.MinWait,
			Max:          maxIdleWait,
			DueCanExtend: true,
			Ready:        workReady(b),
		},
	}, nil
}

// maxIdleWait bounds how long an idle schedule loop sleeps even with a due hint,
// as a safety net for a missed notification or a schedule written without one.
const maxIdleWait = time.Hour

// Start begins the polling loop. Cancel ctx (or call Stop) to shut it down.
func (s *Engine) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	s.wg.Add(1)
	go s.loop(ctx)

	return nil
}

// Stop cancels the polling loop. It is safe to call multiple times.
func (s *Engine) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
}

// WaitForCompletion waits for the polling loop to exit.
func (s *Engine) WaitForCompletion() error {
	s.wg.Wait()
	return nil
}

func (s *Engine) loop(ctx context.Context) {
	defer s.wg.Done()

	budget := s.options.PollInterval
	timer := time.NewTimer(budget)
	defer timer.Stop()

	for {
		nextDue, err := s.tick(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			s.logger.ErrorContext(ctx, "scheduler tick failed", "error", err)
		}

		// Failed ticks keep the full budget. The store reports when the next
		// schedule is due (or a lease expires), so an idle loop sleeps until then;
		// a schedule write or a fresh fire notifies the ready channel.
		if _, alive := s.waiter.Await(ctx, timer, budget, err == nil, nextDue); !alive {
			return
		}
	}
}

func (s *Engine) tick(ctx context.Context) (time.Time, error) {
	now := s.clock.Now()
	claimStart := time.Now()
	claimed, err := s.store.ClaimDueSchedules(ctx, now, now.Add(s.options.LeaseDuration), s.options.BatchSize)
	s.backend.Metrics().Timing(metrickeys.SchedulerClaimDuration, metrics.Tags{}, time.Since(claimStart))
	if err != nil {
		return time.Time{}, err
	}
	s.backend.Metrics().Counter(metrickeys.SchedulerTickClaimed, metrics.Tags{}, int64(len(claimed)))

	for _, schedule := range claimed {
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		s.fire(ctx, schedule, now)
	}

	return s.nextDue(ctx, now), nil
}

// nextDue asks the store when the loop should look again. A store without the
// hint (or an error) leaves the loop on its poll interval.
func (s *Engine) nextDue(ctx context.Context, now time.Time) time.Time {
	reporter, ok := s.store.(backend.ScheduleDueReporter)
	if !ok {
		return time.Time{}
	}

	due, err := reporter.NextScheduleDue(ctx, now)
	if err != nil {
		s.logger.DebugContext(ctx, "could not determine next schedule due", "error", err)
		return time.Time{}
	}

	return due
}

// workReady returns the backend's work notification channel, or nil when it
// cannot notify. Schedule writes signal the same channel.
func workReady(b backend.Backend) <-chan struct{} {
	if n, ok := b.(backend.TaskNotifier); ok {
		return n.TaskReady()
	}

	return nil
}

func (s *Engine) fire(ctx context.Context, schedule *backend.Schedule, now time.Time) {
	fireTime := schedule.NextRunAt

	// If the schedule is past its end, disable it instead of firing.
	if schedule.EndAt != nil && fireTime.After(*schedule.EndAt) {
		s.backend.Metrics().Counter(metrickeys.SchedulerSkipped, metrics.Tags{metrickeys.SchedulerReason: "ended"}, 1)
		schedule.Enabled = false
		if err := s.store.UpdateSchedule(ctx, schedule); err != nil {
			s.logger.ErrorContext(ctx, "disabling ended schedule", "error", err, "schedule_id", schedule.ID)
		}
		s.release(ctx, schedule, "ended schedule")
		return
	}

	// Overlap: optionally skip this fire while the previous instance is active.
	if schedule.Overlap == backend.ScheduleOverlapSkip && schedule.LastInstanceID != "" {
		if s.previousActive(ctx, schedule) {
			s.backend.Metrics().Counter(metrickeys.SchedulerSkipped, metrics.Tags{metrickeys.SchedulerReason: "overlap"}, 1)
			s.advance(ctx, schedule, fireTime, now, "", "")
			return
		}
	}

	instanceID := scheduledInstanceID(schedule.ID, fireTime)
	startedID, executionID, err := s.starter(ctx, StartRequest{
		InstanceID:   instanceID,
		Queue:        schedule.Queue,
		WorkflowName: schedule.WorkflowName,
		Inputs:       schedule.Inputs,
	})
	if err != nil {
		if errors.Is(err, backend.ErrInstanceAlreadyExists) {
			// A previous attempt for this exact fire time already created the
			// instance (e.g. a retry after its lease expired). Treat as fired.
			s.logger.WarnContext(ctx, "schedule instance already exists; treating fire as complete",
				"schedule_id", schedule.ID, "instance_id", instanceID)
			s.backend.Metrics().Counter(metrickeys.SchedulerFired, metrics.Tags{}, 1)
			s.advance(ctx, schedule, fireTime, now, "", "")
			return
		}

		s.backend.Metrics().Counter(metrickeys.SchedulerErrors, metrics.Tags{}, 1)
		s.logger.ErrorContext(ctx, "creating scheduled workflow instance", "error", err, "schedule_id", schedule.ID)
		s.release(ctx, schedule, "failed fire")
		return
	}

	if startedID == "" {
		startedID = instanceID
	}

	s.logger.DebugContext(ctx, "started scheduled workflow instance",
		"schedule_id", schedule.ID,
		"workflow", schedule.WorkflowName,
		"instance_id", startedID,
		"execution_id", executionID,
	)
	s.backend.Metrics().Counter(metrickeys.SchedulerFired, metrics.Tags{}, 1)

	s.advance(ctx, schedule, fireTime, now, startedID, executionID)
}

// release clears a claim without advancing, logging a failure to do so.
func (s *Engine) release(ctx context.Context, schedule *backend.Schedule, reason string) {
	if err := s.store.ReleaseSchedule(ctx, schedule.ID); err != nil {
		s.logger.ErrorContext(ctx, "releasing schedule", "error", err, "schedule_id", schedule.ID, "reason", reason)
	}
}

func (s *Engine) advance(ctx context.Context, schedule *backend.Schedule, fireTime, now time.Time, instanceID, executionID string) {
	next, err := s.resolver.NextRun(triggerOf(schedule), fireTime, now, schedule.Catchup)
	if err != nil {
		// A schedule that cannot produce a next run would otherwise spin; disable it.
		s.logger.ErrorContext(ctx, "computing next schedule run; disabling schedule",
			"error", err, "schedule_id", schedule.ID)
		schedule.Enabled = false
		schedule.NextRunAt = now.AddDate(100, 0, 0)
		if uerr := s.store.UpdateSchedule(ctx, schedule); uerr != nil {
			s.logger.ErrorContext(ctx, "disabling schedule", "error", uerr, "schedule_id", schedule.ID)
		}
		s.release(ctx, schedule, "no next run")
		return
	}

	if err := s.store.AdvanceSchedule(ctx, schedule.ID, fireTime, next, now, instanceID, executionID); err != nil {
		if errors.Is(err, backend.ErrScheduleStale) {
			s.logger.WarnContext(ctx, "schedule was advanced by another process", "schedule_id", schedule.ID)
			return
		}
		s.logger.ErrorContext(ctx, "advancing schedule", "error", err, "schedule_id", schedule.ID)
	}
}

// previousActive reports whether the instance created by the last fire is still
// running.
func (s *Engine) previousActive(ctx context.Context, schedule *backend.Schedule) bool {
	state, err := s.backend.GetWorkflowInstanceState(ctx, &core.WorkflowInstance{
		InstanceID:  schedule.LastInstanceID,
		ExecutionID: schedule.LastExecutionID,
	})
	if err != nil {
		if errors.Is(err, backend.ErrInstanceNotFound) {
			return false
		}
		// Be conservative: on an unknown error, assume active to avoid overlapping.
		s.logger.WarnContext(ctx, "checking previous scheduled instance state",
			"error", err, "schedule_id", schedule.ID)
		return true
	}
	return state == core.WorkflowInstanceStateActive
}

func triggerOf(schedule *backend.Schedule) sched.Trigger {
	return sched.Trigger{
		Cron:     schedule.Cron,
		Interval: schedule.Interval,
		TimeZone: schedule.TimeZone,
		StartAt:  schedule.StartAt,
	}
}

// scheduledInstanceID derives a deterministic, addressable instance ID for a
// single fire. Determinism makes retries idempotent: a replayed fire for the
// same time maps to the same instance.
func scheduledInstanceID(scheduleID string, fireTime time.Time) string {
	return fmt.Sprintf("%s-%s", scheduleID, strconv.FormatInt(fireTime.UTC().UnixNano(), 36))
}
