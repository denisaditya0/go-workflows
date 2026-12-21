package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
	sched "github.com/denisaditya0/go-workflows/v2/internal/schedule"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// MaxScheduleIDLength matches the schedules.id column width.
const MaxScheduleIDLength = core.MaxScheduleIDLength

// MinScheduleInterval is the smallest interval a schedule may use. Sub-millisecond
// intervals cannot be honoured by the poll loop and only risk instance floods;
// catch-up itself is O(1), so this is a policy floor rather than a correctness
// guard.
const MinScheduleInterval = time.Millisecond

// ErrSchedulesNotSupported is returned when the backend does not implement
// backend.ScheduleStore.
var ErrSchedulesNotSupported = errors.New("backend does not support schedules")

// ScheduleSpec is a convenient, user-facing description of a schedule. Args are
// converted with the backend's converter, like CreateWorkflowInstance.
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
	// Must be at least MinScheduleInterval.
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

// SyncOptions controls Sync's deletion behavior.
type SyncOptions struct {
	// DeleteMissing removes prefixed schedules no longer present in the specs.
	// Prefix is required for deletion, so the zero value deletes nothing.
	DeleteMissing bool
	Prefix        string
}

// SyncResult reports what Sync changed.
type SyncResult struct {
	Created   []string
	Updated   []string
	Unchanged []string
	Deleted   []string
}

// ScheduleClient manages durable schedule definitions. The worker (or a
// dedicated process) fires them; this type only writes the schedules table.
type ScheduleClient struct {
	backend  backend.Backend
	store    backend.ScheduleStore
	clock    clock.Clock
	logger   *slog.Logger
	resolver *sched.Resolver
}

// Schedules returns a client for durable schedule definitions. It is safe to
// call repeatedly; each client owns its own parse caches. Methods return
// ErrSchedulesNotSupported when the backend cannot store schedules.
func (c *Client) Schedules() *ScheduleClient {
	store, _ := c.backend.(backend.ScheduleStore)

	logger := c.backend.Options().Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &ScheduleClient{
		backend:  c.backend,
		store:    store,
		clock:    c.clock,
		logger:   logger,
		resolver: sched.NewResolver(),
	}
}

// Create validates and persists a new schedule, computing its first run time.
func (sc *ScheduleClient) Create(ctx context.Context, spec ScheduleSpec) (*backend.Schedule, error) {
	schedule, err := sc.buildSchedule(ctx, spec)
	if err != nil {
		return nil, err
	}

	if err := sc.store.CreateSchedule(ctx, schedule); err != nil {
		return nil, err
	}

	return schedule, nil
}

func (sc *ScheduleClient) buildSchedule(ctx context.Context, spec ScheduleSpec) (*backend.Schedule, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}
	if err := validateScheduleID(spec.ID); err != nil {
		return nil, err
	}

	workflowName, err := workflow.ResolveWorkflowName(spec.Workflow)
	if err != nil {
		return nil, err
	}
	if err := core.ValidateWorkflowName(workflowName); err != nil {
		return nil, err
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
	if spec.Interval > 0 && spec.Interval < MinScheduleInterval {
		return nil, fmt.Errorf("interval %s is below the minimum of %s", spec.Interval, MinScheduleInterval)
	}
	if spec.Cron != "" {
		if err := sc.resolver.ValidateCron(spec.Cron); err != nil {
			return nil, fmt.Errorf("invalid cron expression: %w", err)
		}
	}

	tz := spec.TimeZone
	if tz == "" {
		tz = "UTC"
	}
	if err := sc.resolver.ValidateTimeZone(tz); err != nil {
		return nil, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}

	inputs, err := workflow.EncodeInputs(sc.backend.Options().Converter, "schedule", spec.Args...)
	if err != nil {
		return nil, err
	}

	now := sc.clock.Now()
	first, err := sc.resolver.FirstRun(scheduleTrigger(spec.Cron, spec.Interval, tz, spec.StartAt), now)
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

// Update replaces a schedule's definition. The ID is taken from spec. Its trigger
// (cron/interval, timezone, start/end) is re-evaluated from now when it changes;
// run metadata and the current next-run are preserved otherwise. When spec.Enabled
// is nil the existing enabled state is kept.
func (sc *ScheduleClient) Update(ctx context.Context, spec ScheduleSpec) (*backend.Schedule, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}

	existing, err := sc.store.GetSchedule(ctx, spec.ID)
	if err != nil {
		return nil, err
	}

	updated, err := sc.buildSchedule(ctx, spec)
	if err != nil {
		return nil, err
	}

	updated.LastRunAt = existing.LastRunAt
	updated.LastInstanceID = existing.LastInstanceID
	updated.LastExecutionID = existing.LastExecutionID
	updated.NumFired = existing.NumFired
	updated.CreatedAt = existing.CreatedAt

	if spec.Enabled == nil {
		updated.Enabled = existing.Enabled
	}

	triggerChanged := existing.Cron != updated.Cron ||
		existing.Interval != updated.Interval ||
		existing.TimeZone != updated.TimeZone ||
		!timePtrEqual(existing.StartAt, updated.StartAt) ||
		!timePtrEqual(existing.EndAt, updated.EndAt)
	turningOn := !existing.Enabled && updated.Enabled

	if !triggerChanged && !turningOn {
		updated.NextRunAt = existing.NextRunAt
	}

	if err := sc.store.UpdateSchedule(ctx, updated); err != nil {
		return nil, err
	}

	return updated, nil
}

func timePtrEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// Sync reconciles declarative schedules: create missing, update changed, leave
// identical ones alone. With DeleteMissing+Prefix it also deletes prefixed
// schedules no longer declared. Idempotent; safe to call from every replica.
func (sc *ScheduleClient) Sync(ctx context.Context, specs []ScheduleSpec, opts *SyncOptions) (*SyncResult, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}

	result := &SyncResult{}
	desired := make(map[string]struct{}, len(specs))

	for _, spec := range specs {
		desired[spec.ID] = struct{}{}

		existing, err := sc.store.GetSchedule(ctx, spec.ID)
		if err != nil {
			if !errors.Is(err, backend.ErrScheduleNotFound) {
				return nil, fmt.Errorf("getting schedule %q: %w", spec.ID, err)
			}
			if _, err := sc.Create(ctx, spec); err != nil {
				return nil, fmt.Errorf("creating schedule %q: %w", spec.ID, err)
			}
			result.Created = append(result.Created, spec.ID)
			continue
		}

		changed, err := sc.scheduleChanged(ctx, existing, spec)
		if err != nil {
			return nil, err
		}
		if !changed {
			result.Unchanged = append(result.Unchanged, spec.ID)
			continue
		}

		if _, err := sc.Update(ctx, spec); err != nil {
			return nil, fmt.Errorf("updating schedule %q: %w", spec.ID, err)
		}
		result.Updated = append(result.Updated, spec.ID)
	}

	if opts != nil && opts.DeleteMissing && opts.Prefix != "" {
		// Page through the store so memory stays bounded regardless of how many
		// schedules exist. Deleting inside a page is safe: keyset pagination
		// continues after the last ID, which we never delete out from under it.
		const syncPageSize = 200
		afterID := ""
		for {
			page, err := sc.ListPage(ctx, syncPageSize, afterID)
			if err != nil {
				return nil, err
			}
			if len(page) == 0 {
				break
			}
			previousAfterID := afterID
			for _, schedule := range page {
				afterID = schedule.ID
				if !strings.HasPrefix(schedule.ID, opts.Prefix) {
					continue
				}
				if _, ok := desired[schedule.ID]; ok {
					continue
				}
				if err := sc.Delete(ctx, schedule.ID); err != nil {
					return nil, fmt.Errorf("deleting schedule %q: %w", schedule.ID, err)
				}
				result.Deleted = append(result.Deleted, schedule.ID)
			}
			if afterID == previousAfterID {
				// Store did not advance its cursor; stop rather than spin.
				break
			}
		}
	}

	return result, nil
}

// scheduleChanged reports whether spec differs in any managed field. An unset
// spec.Enabled means "leave as-is".
func (sc *ScheduleClient) scheduleChanged(ctx context.Context, existing *backend.Schedule, spec ScheduleSpec) (bool, error) {
	desired, err := sc.buildSchedule(ctx, spec)
	if err != nil {
		return false, fmt.Errorf("validating schedule %q: %w", spec.ID, err)
	}

	if existing.WorkflowName != desired.WorkflowName ||
		existing.Queue != desired.Queue ||
		existing.Cron != desired.Cron ||
		existing.Interval != desired.Interval ||
		existing.TimeZone != desired.TimeZone ||
		existing.Overlap != desired.Overlap ||
		existing.Catchup != desired.Catchup ||
		!timePtrEqual(existing.StartAt, desired.StartAt) ||
		!timePtrEqual(existing.EndAt, desired.EndAt) {
		return true, nil
	}

	if spec.Enabled != nil && existing.Enabled != desired.Enabled {
		return true, nil
	}

	return !equalInputs(existing.Inputs, desired.Inputs), nil
}

func equalInputs(a, b []payload.Payload) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// Delete removes a schedule.
func (sc *ScheduleClient) Delete(ctx context.Context, id string) error {
	if err := sc.validate(); err != nil {
		return err
	}
	return sc.store.DeleteSchedule(ctx, id)
}

// Get returns a schedule by ID.
func (sc *ScheduleClient) Get(ctx context.Context, id string) (*backend.Schedule, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}
	return sc.store.GetSchedule(ctx, id)
}

// List returns all schedules.
func (sc *ScheduleClient) List(ctx context.Context) ([]*backend.Schedule, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}
	return sc.store.ListSchedules(ctx)
}

// ListPage returns up to limit schedules ordered by ID, starting after afterID.
// A non-positive limit returns all schedules. It uses the backend's paginated
// query when available and falls back to filtering List in memory otherwise.
func (sc *ScheduleClient) ListPage(ctx context.Context, limit int, afterID string) ([]*backend.Schedule, error) {
	if err := sc.validate(); err != nil {
		return nil, err
	}

	if pager, ok := sc.store.(backend.SchedulePager); ok {
		return pager.ListSchedulesPage(ctx, limit, afterID)
	}

	all, err := sc.store.ListSchedules(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })

	out := make([]*backend.Schedule, 0, len(all))
	for _, schedule := range all {
		if afterID != "" && schedule.ID <= afterID {
			continue
		}
		out = append(out, schedule)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

// Pause stops a schedule from firing until it is resumed.
func (sc *ScheduleClient) Pause(ctx context.Context, id string) error {
	if err := sc.validate(); err != nil {
		return err
	}

	schedule, err := sc.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}
	schedule.Enabled = false
	return sc.store.UpdateSchedule(ctx, schedule)
}

// Resume re-enables a paused schedule, recomputing its next run from now.
func (sc *ScheduleClient) Resume(ctx context.Context, id string) error {
	if err := sc.validate(); err != nil {
		return err
	}

	schedule, err := sc.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}

	now := sc.clock.Now()
	next, err := sc.resolver.NextRun(scheduleTrigger(schedule.Cron, schedule.Interval, schedule.TimeZone, schedule.StartAt), now, now, schedule.Catchup)
	if err != nil {
		return err
	}

	schedule.Enabled = true
	schedule.NextRunAt = next
	return sc.store.UpdateSchedule(ctx, schedule)
}

// Trigger makes a schedule due immediately, without changing its trigger.
func (sc *ScheduleClient) Trigger(ctx context.Context, id string) error {
	if err := sc.validate(); err != nil {
		return err
	}

	schedule, err := sc.store.GetSchedule(ctx, id)
	if err != nil {
		return err
	}
	schedule.NextRunAt = sc.clock.Now()
	return sc.store.UpdateSchedule(ctx, schedule)
}

func (sc *ScheduleClient) validate() error {
	if sc.store == nil {
		return ErrSchedulesNotSupported
	}
	return nil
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

func scheduleTrigger(cronExpr string, interval time.Duration, tz string, startAt *time.Time) sched.Trigger {
	return sched.Trigger{
		Cron:     cronExpr,
		Interval: interval,
		TimeZone: tz,
		StartAt:  startAt,
	}
}
