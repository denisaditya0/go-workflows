package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

// ScheduleSpec is a convenient, user-facing description of a schedule. Args are
// converted with the backend's converter, like client.CreateWorkflowInstance.
type ScheduleSpec struct {
	// ID is the stable identifier of the schedule. Required, max 200 chars.
	ID string

	// Workflow is either a workflow function or its registered name.
	Workflow workflow.Workflow

	// Queue is the queue to start instances on. Defaults to the default queue.
	Queue workflow.Queue

	// Args are the workflow arguments.
	Args []any

	// Cron is a 5/6-field cron expression or an @macro (e.g. "@every 5m").
	// Mutually exclusive with Interval.
	Cron string

	// Interval is a fixed delay between fires. Mutually exclusive with Cron.
	Interval time.Duration

	// TimeZone is the IANA timezone used for Cron. Defaults to UTC.
	TimeZone string

	// StartAt, if set, prevents firing before this time.
	StartAt *time.Time

	// EndAt, if set, disables the schedule after this time.
	EndAt *time.Time

	// Enabled defaults to true when nil.
	Enabled *bool

	Overlap backend.ScheduleOverlapPolicy
	Catchup backend.ScheduleCatchupPolicy
}

// Store exposes the underlying schedule store for advanced management.
func (s *Scheduler) Store() backend.ScheduleStore {
	return s.store
}

// Create validates and persists a new schedule, computing its first run time.
func (s *Scheduler) Create(ctx context.Context, spec ScheduleSpec) (*backend.Schedule, error) {
	schedule, err := s.buildSchedule(ctx, spec)
	if err != nil {
		return nil, err
	}

	if err := s.store.CreateSchedule(ctx, schedule); err != nil {
		return nil, err
	}

	return schedule, nil
}

func (s *Scheduler) buildSchedule(ctx context.Context, spec ScheduleSpec) (*backend.Schedule, error) {
	if err := validateScheduleID(spec.ID); err != nil {
		return nil, err
	}

	workflowName, err := workflow.ResolveWorkflowName(spec.Workflow)
	if err != nil {
		return nil, err
	}
	if len(workflowName) > 128 {
		return nil, fmt.Errorf("workflow name too long: %d > 128", len(workflowName))
	}

	if spec.StartAt != nil && spec.EndAt != nil && spec.EndAt.Before(*spec.StartAt) {
		return nil, errors.New("EndAt must not be before StartAt")
	}

	queue := spec.Queue
	if queue == "" {
		queue = workflow.QueueDefault
	}
	if err := core.ValidQueue(queue); err != nil {
		return nil, fmt.Errorf("invalid queue %q: %w", queue, err)
	}

	if (spec.Cron == "") == (spec.Interval <= 0) {
		return nil, errors.New("exactly one of Cron or a positive Interval must be set")
	}
	if spec.Cron != "" {
		if err := validateCron(spec.Cron); err != nil {
			return nil, fmt.Errorf("invalid cron expression: %w", err)
		}
	}

	tz := spec.TimeZone
	if tz == "" {
		tz = "UTC"
	}
	if _, err := s.location(tz); err != nil {
		return nil, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}

	inputs, err := workflow.EncodeInputs(s.backend.Options().Converter, "schedule", spec.Args...)
	if err != nil {
		return nil, err
	}

	now := s.clock.Now()
	first, err := s.firstRun(spec.Cron, spec.Interval, tz, spec.StartAt, now)
	if err != nil {
		return nil, err
	}

	enabled := true
	if spec.Enabled != nil {
		enabled = *spec.Enabled
	}

	return &backend.Schedule{
		ID:           spec.ID,
		WorkflowName: workflowName,
		Queue:        queue,
		Inputs:       inputs,
		Cron:         spec.Cron,
		Interval:     spec.Interval,
		TimeZone:     tz,
		StartAt:      spec.StartAt,
		EndAt:        spec.EndAt,
		Enabled:      enabled,
		Overlap:      spec.Overlap,
		Catchup:      spec.Catchup,
		NextRunAt:    first,
	}, nil
}

// Delete removes a schedule.
func (s *Scheduler) Delete(ctx context.Context, id string) error {
	return s.store.DeleteSchedule(ctx, id)
}

// Get returns a schedule by ID.
func (s *Scheduler) Get(ctx context.Context, id string) (*backend.Schedule, error) {
	return s.store.GetSchedule(ctx, id)
}

// List returns all schedules.
func (s *Scheduler) List(ctx context.Context) ([]*backend.Schedule, error) {
	return s.store.ListSchedules(ctx)
}

// Pause stops a schedule from firing until it is resumed.
func (s *Scheduler) Pause(ctx context.Context, id string) error {
	schedule, err := s.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}
	schedule.Enabled = false
	return s.store.UpdateSchedule(ctx, schedule)
}

// Resume re-enables a paused schedule, recomputing its next run from now.
func (s *Scheduler) Resume(ctx context.Context, id string) error {
	schedule, err := s.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}

	next, err := s.nextRun(schedule, s.clock.Now(), s.clock.Now())
	if err != nil {
		return err
	}

	schedule.Enabled = true
	schedule.NextRunAt = next
	return s.store.UpdateSchedule(ctx, schedule)
}

// Trigger makes a schedule due immediately, without changing its trigger.
func (s *Scheduler) Trigger(ctx context.Context, id string) error {
	schedule, err := s.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}
	schedule.NextRunAt = s.clock.Now()
	return s.store.UpdateSchedule(ctx, schedule)
}

func validateScheduleID(id string) error {
	if id == "" {
		return errors.New("schedule ID must not be empty")
	}
	if len(id) > MaxScheduleIDLength {
		return fmt.Errorf("schedule ID too long: %d > %d", len(id), MaxScheduleIDLength)
	}
	return nil
}
