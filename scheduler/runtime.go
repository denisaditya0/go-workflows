// Package scheduler adds durable, cron- and interval-driven triggers to the
// engine. A schedule lives in the backend and, when due, creates a workflow
// instance. The runtime can run embedded in the worker or as a standalone
// process pointed at the same PostgreSQL database, so scheduling can be scaled
// or operated independently of execution.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/metrics"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/common/metrickeys"
	sched "github.com/denisaditya0/go-workflows/internal/schedule"
)

// Scheduler owns schedule management and the polling loop.
type Scheduler struct {
	backend backend.Backend
	store   backend.ScheduleStore
	client  *client.Client

	options  Options
	logger   *slog.Logger
	clock    clock.Clock
	resolver *sched.Resolver

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// New creates a scheduler for backend. It returns ErrSchedulesNotSupported if the
// backend does not implement backend.ScheduleStore.
func New(b backend.Backend, options *Options) (*Scheduler, error) {
	store, ok := b.(backend.ScheduleStore)
	if !ok {
		return nil, ErrSchedulesNotSupported
	}

	opts := DefaultOptions
	if options != nil {
		opts = *options
	}
	opts.applyDefaults()

	return &Scheduler{
		backend:  b,
		store:    store,
		client:   client.New(b, opts.ClientOptions...),
		options:  opts,
		logger:   b.Options().Logger,
		clock:    clock.New(),
		resolver: sched.NewResolver(),
	}, nil
}

// Start begins the polling loop. Cancel ctx (or call Stop) to shut it down.
func (s *Scheduler) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	s.wg.Add(1)
	go s.loop(ctx)

	return nil
}

// Stop cancels the polling loop. It is safe to call multiple times.
func (s *Scheduler) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
}

// WaitForCompletion waits for the polling loop to exit.
func (s *Scheduler) WaitForCompletion() error {
	s.wg.Wait()
	return nil
}

func (s *Scheduler) loop(ctx context.Context) {
	defer s.wg.Done()

	ticker := time.NewTicker(s.options.PollInterval)
	defer ticker.Stop()

	for {
		if err := s.tick(ctx); err != nil && !errors.Is(err, context.Canceled) {
			s.logger.ErrorContext(ctx, "scheduler tick failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) tick(ctx context.Context) error {
	now := s.clock.Now()
	claimStart := time.Now()
	claimed, err := s.store.ClaimDueSchedules(ctx, now, now.Add(s.options.LeaseDuration), s.options.BatchSize)
	s.backend.Metrics().Timing(metrickeys.SchedulerClaimDuration, metrics.Tags{}, time.Since(claimStart))
	if err != nil {
		return err
	}
	s.backend.Metrics().Counter(metrickeys.SchedulerTickClaimed, metrics.Tags{}, int64(len(claimed)))

	for _, schedule := range claimed {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.fire(ctx, schedule, now)
	}

	return nil
}

func (s *Scheduler) fire(ctx context.Context, schedule *backend.Schedule, now time.Time) {
	fireTime := schedule.NextRunAt

	// If the schedule is past its end, disable it instead of firing.
	if schedule.EndAt != nil && fireTime.After(*schedule.EndAt) {
		s.backend.Metrics().Counter(metrickeys.SchedulerSkipped, metrics.Tags{metrickeys.SchedulerReason: "ended"}, 1)
		schedule.Enabled = false
		if err := s.store.UpdateSchedule(ctx, schedule); err != nil {
			s.logger.ErrorContext(ctx, "disabling ended schedule", "error", err, "schedule_id", schedule.ID)
		}
		_ = s.store.ReleaseSchedule(ctx, schedule.ID)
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
	wfi, err := s.client.CreateWorkflowInstanceWithInputs(ctx, client.WorkflowInstanceOptions{
		Queue:      schedule.Queue,
		InstanceID: instanceID,
	}, schedule.WorkflowName, schedule.Inputs)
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
		if relErr := s.store.ReleaseSchedule(ctx, schedule.ID); relErr != nil {
			s.logger.ErrorContext(ctx, "releasing schedule", "error", relErr, "schedule_id", schedule.ID)
		}
		return
	}

	s.logger.DebugContext(ctx, "started scheduled workflow instance",
		"schedule_id", schedule.ID,
		"workflow", schedule.WorkflowName,
		"instance_id", wfi.InstanceID,
		"execution_id", wfi.ExecutionID,
	)
	s.backend.Metrics().Counter(metrickeys.SchedulerFired, metrics.Tags{}, 1)

	s.advance(ctx, schedule, fireTime, now, wfi.InstanceID, wfi.ExecutionID)
}

func (s *Scheduler) advance(ctx context.Context, schedule *backend.Schedule, fireTime, now time.Time, instanceID, executionID string) {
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
		_ = s.store.ReleaseSchedule(ctx, schedule.ID)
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
func (s *Scheduler) previousActive(ctx context.Context, schedule *backend.Schedule) bool {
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
