package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
)

// Compile-time check that the Postgres backend hosts schedules.
var _ backend.ScheduleStore = (*postgresBackend)(nil)
var _ backend.SchedulePager = (*postgresBackend)(nil)
var _ backend.ScheduleDueReporter = (*postgresBackend)(nil)

// scheduleColumns is the canonical, ordered list of schedule columns. It is the
// single source of truth for SELECT statements, prefixed queries, and the scan
// order in scanSchedule; keep them in sync when adding a column.
var scheduleColumns = []string{
	"id", "workflow_name", "queue", "inputs", "cron_expression", "interval_ns",
	"timezone", "start_at", "end_at", "enabled", "overlap_policy", "catchup_policy",
	"next_run_at", "last_run_at", "last_instance_id", "last_execution_id",
	"num_fired", "created_at", "updated_at",
}

var scheduleSelectColumns = strings.Join(scheduleColumns, ", ")

func (pb *postgresBackend) CreateSchedule(ctx context.Context, schedule *backend.Schedule) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	inputs, err := marshalScheduleInputs(schedule.Inputs)
	if err != nil {
		return err
	}

	_, err = pb.db.ExecContext(ctx,
		`INSERT INTO schedules
			(id, workflow_name, queue, inputs, cron_expression, interval_ns, timezone,
			 start_at, end_at, enabled, overlap_policy, catchup_policy, next_run_at,
			 last_run_at, last_instance_id, last_execution_id, num_fired)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		schedule.ID,
		schedule.WorkflowName,
		string(schedule.Queue),
		inputs,
		nullString(schedule.Cron),
		nullInterval(schedule.Interval),
		timezoneOrUTC(schedule.TimeZone),
		schedule.StartAt,
		schedule.EndAt,
		schedule.Enabled,
		int(schedule.Overlap),
		int(schedule.Catchup),
		schedule.NextRunAt,
		schedule.LastRunAt,
		nullString(schedule.LastInstanceID),
		nullString(schedule.LastExecutionID),
		schedule.NumFired,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("schedule %q already exists: %w", schedule.ID, err)
		}
		return fmt.Errorf("creating schedule: %w", err)
	}

	pb.notifyReady()

	return nil
}

func (pb *postgresBackend) UpdateSchedule(ctx context.Context, schedule *backend.Schedule) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	inputs, err := marshalScheduleInputs(schedule.Inputs)
	if err != nil {
		return err
	}

	// Clearing locked_until lets an edit take effect immediately instead of being
	// blocked until the in-flight claim's lease expires. Fires are idempotent per
	// fire time, so releasing an active lease is safe.
	res, err := pb.db.ExecContext(ctx,
		`UPDATE schedules SET
			workflow_name = $2, queue = $3, inputs = $4, cron_expression = $5,
			interval_ns = $6, timezone = $7, start_at = $8, end_at = $9,
			enabled = $10, overlap_policy = $11, catchup_policy = $12,
			next_run_at = $13, locked_until = NULL, updated_at = CURRENT_TIMESTAMP
		 WHERE id = $1`,
		schedule.ID,
		schedule.WorkflowName,
		string(schedule.Queue),
		inputs,
		nullString(schedule.Cron),
		nullInterval(schedule.Interval),
		timezoneOrUTC(schedule.TimeZone),
		schedule.StartAt,
		schedule.EndAt,
		schedule.Enabled,
		int(schedule.Overlap),
		int(schedule.Catchup),
		schedule.NextRunAt,
	)
	if err != nil {
		return fmt.Errorf("updating schedule: %w", err)
	}

	if err := expectScheduleRow(res, schedule.ID); err != nil {
		return err
	}

	pb.notifyReady()

	return nil
}

func (pb *postgresBackend) DeleteSchedule(ctx context.Context, id string) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	res, err := pb.db.ExecContext(ctx, `DELETE FROM schedules WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("deleting schedule: %w", err)
	}

	if err := expectScheduleRow(res, id); err != nil {
		return err
	}

	pb.notifyReady()

	return nil
}

// NextScheduleDue implements backend.ScheduleDueReporter. It returns the earliest
// of: the next run of a schedule that is not currently leased, and the expiry of
// the earliest lease (so the loop retries a crashed fire promptly). Disabled
// schedules are ignored.
func (pb *postgresBackend) NextScheduleDue(ctx context.Context, now time.Time) (time.Time, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()

	var due sql.NullTime
	err := pb.db.QueryRowContext(ctx, `
		SELECT MIN(due) FROM (
			SELECT next_run_at AS due FROM schedules
			WHERE enabled AND (locked_until IS NULL OR locked_until <= $1)
			UNION ALL
			SELECT locked_until AS due FROM schedules
			WHERE enabled AND locked_until IS NOT NULL AND locked_until > $1
		) due_times`, now).Scan(&due)
	if err != nil {
		return time.Time{}, fmt.Errorf("querying next schedule due: %w", err)
	}
	if !due.Valid {
		return time.Time{}, nil
	}

	return due.Time.UTC(), nil
}

func (pb *postgresBackend) GetSchedule(ctx context.Context, id string) (*backend.Schedule, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	row := pb.db.QueryRowContext(ctx, `SELECT `+scheduleSelectColumns+` FROM schedules WHERE id = $1`, id)
	s, err := scanSchedule(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, backend.ErrScheduleNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("getting schedule: %w", err)
	}
	return s, nil
}

func (pb *postgresBackend) ListSchedules(ctx context.Context) ([]*backend.Schedule, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	return pb.ListSchedulesPage(ctx, 0, "")
}

// ListSchedulesPage returns up to limit schedules ordered by ID, after afterID.
func (pb *postgresBackend) ListSchedulesPage(ctx context.Context, limit int, afterID string) ([]*backend.Schedule, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	args := make([]any, 0, 2)
	where := ""
	if afterID != "" {
		args = append(args, afterID)
		where = " WHERE id > $1"
	}

	query := `SELECT ` + scheduleSelectColumns + ` FROM schedules` + where + ` ORDER BY id`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}

	rows, err := pb.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("listing schedules: %w", err)
	}
	defer rows.Close()

	var schedules []*backend.Schedule
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, fmt.Errorf("scanning schedule: %w", err)
		}
		schedules = append(schedules, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("listing schedules: %w", err)
	}

	return schedules, nil
}

func (pb *postgresBackend) ClaimDueSchedules(ctx context.Context, now, leaseUntil time.Time, limit int) ([]*backend.Schedule, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if limit <= 0 {
		return nil, nil
	}

	rows, err := pb.db.QueryContext(ctx,
		`WITH due AS (
			SELECT id FROM schedules
			WHERE enabled
			  AND next_run_at <= $1
			  AND (locked_until IS NULL OR locked_until <= $1)
			  AND (start_at IS NULL OR start_at <= $1)
			ORDER BY next_run_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		 )
		 UPDATE schedules s
		 SET locked_until = $2
		 FROM due
		 WHERE s.id = due.id
		 RETURNING `+prefixedScheduleColumns("s."),
		now, leaseUntil, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("claiming due schedules: %w", err)
	}
	defer rows.Close()

	var schedules []*backend.Schedule
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, fmt.Errorf("scanning claimed schedule: %w", err)
		}
		schedules = append(schedules, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claiming due schedules: %w", err)
	}

	return schedules, nil
}

func (pb *postgresBackend) AdvanceSchedule(ctx context.Context, id string, expectedNextRunAt, nextRunAt, firedAt time.Time, instanceID, executionID string) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	var fired int
	if instanceID != "" {
		fired = 1
	}

	res, err := pb.db.ExecContext(ctx,
		`UPDATE schedules SET
			next_run_at = $3,
			last_run_at = $4,
			last_instance_id = CASE WHEN $5 <> '' THEN $5 ELSE last_instance_id END,
			last_execution_id = CASE WHEN $6 <> '' THEN $6 ELSE last_execution_id END,
			num_fired = num_fired + $7,
			locked_until = NULL,
			updated_at = CURRENT_TIMESTAMP
		 WHERE id = $1 AND next_run_at = $2`,
		id, expectedNextRunAt, nextRunAt, firedAt, instanceID, executionID, fired,
	)
	if err != nil {
		return fmt.Errorf("advancing schedule: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("advancing schedule: %w", err)
	}
	if rows == 0 {
		return backend.ErrScheduleStale
	}

	return nil
}

func (pb *postgresBackend) ReleaseSchedule(ctx context.Context, id string) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	_, err := pb.db.ExecContext(ctx,
		`UPDATE schedules SET locked_until = NULL, updated_at = CURRENT_TIMESTAMP WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("releasing schedule: %w", err)
	}
	return nil
}

func prefixedScheduleColumns(prefix string) string {
	cols := make([]string, len(scheduleColumns))
	for i, c := range scheduleColumns {
		cols[i] = prefix + c
	}
	return strings.Join(cols, ", ")
}

type scheduleScanner interface {
	Scan(dest ...any) error
}

func scanSchedule(row scheduleScanner) (*backend.Schedule, error) {
	var s backend.Schedule
	var queue string
	var inputs []byte
	var cron, lastInstanceID, lastExecID sql.NullString
	var intervalNS sql.NullInt64
	var startAt, endAt, lastRunAt sql.NullTime
	var overlap, catchup int

	if err := row.Scan(
		&s.ID, &s.WorkflowName, &queue, &inputs, &cron, &intervalNS,
		&s.TimeZone, &startAt, &endAt, &s.Enabled, &overlap, &catchup,
		&s.NextRunAt, &lastRunAt, &lastInstanceID, &lastExecID, &s.NumFired,
		&s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return nil, err
	}

	s.Queue = core.Queue(queue)
	s.Overlap = backend.ScheduleOverlapPolicy(overlap)
	s.Catchup = backend.ScheduleCatchupPolicy(catchup)
	s.Cron = cron.String
	if intervalNS.Valid {
		s.Interval = time.Duration(intervalNS.Int64)
	}
	if startAt.Valid {
		s.StartAt = &startAt.Time
	}
	if endAt.Valid {
		s.EndAt = &endAt.Time
	}
	if lastRunAt.Valid {
		s.LastRunAt = &lastRunAt.Time
	}
	s.LastInstanceID = lastInstanceID.String
	s.LastExecutionID = lastExecID.String

	if len(inputs) > 0 {
		if err := json.Unmarshal(inputs, &s.Inputs); err != nil {
			return nil, fmt.Errorf("unmarshaling schedule inputs: %w", err)
		}
	}
	return &s, nil
}

func marshalScheduleInputs(inputs []payload.Payload) ([]byte, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	b, err := json.Marshal(inputs)
	if err != nil {
		return nil, fmt.Errorf("marshaling schedule inputs: %w", err)
	}
	return b, nil
}

func expectScheduleRow(res sql.Result, id string) error {
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return fmt.Errorf("schedule %q: %w", id, backend.ErrScheduleNotFound)
	}
	return nil
}

func nullString(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

func nullInterval(d time.Duration) *int64 {
	if d <= 0 {
		return nil
	}
	ns := d.Nanoseconds()
	return &ns
}

func timezoneOrUTC(tz string) string {
	if tz == "" {
		return "UTC"
	}
	return tz
}
