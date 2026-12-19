package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

func (pb *postgresBackend) PrepareActivityQueues(ctx context.Context, queues []workflow.Queue) error {
	return nil
}

// GetActivityTask returns a pending activity task or nil if there are no pending activities
func (pb *postgresBackend) GetActivityTask(ctx context.Context, queues []workflow.Queue) (*backend.ActivityTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tasks, err := pb.GetActivityTasks(ctx, queues, 1)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

// GetActivityTasks claims up to limit pending activities in a single transaction.
func (pb *postgresBackend) GetActivityTasks(ctx context.Context, queues []workflow.Queue, limit int) ([]*backend.ActivityTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if limit <= 0 {
		return nil, nil
	}
	if limit == 1 {
		t, err := pb.getActivityTaskSingle(ctx, queues)
		if err != nil || t == nil {
			return nil, err
		}
		return []*backend.ActivityTask{t}, nil
	}
	return pb.getActivityTasksBatch(ctx, queues, limit)
}

func (pb *postgresBackend) getActivityTasksBatch(ctx context.Context, queues []workflow.Queue, limit int) ([]*backend.ActivityTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if len(queues) == 0 {
		return nil, errors.New("no queues provided")
	}

	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	now := time.Now()

	args := make([]any, 0, len(queues)+4)
	args = append(args,
		now,                                     // $1 locked_until compare
		now.Add(pb.options.ActivityLockTimeout), // $2 new locked_until
		pb.workerName,                           // $3 worker
	)
	for _, q := range queues {
		args = append(args, string(q))
	}
	systemIdx := len(args) + 1
	args = append(args, string(core.QueueSystem))
	queuePH := pgPlaceholders(4, len(queues))
	limitIdx := len(args) + 1
	args = append(args, limit)

	query := fmt.Sprintf(`WITH due AS (
			SELECT a.id
			FROM activities a
			WHERE (a.locked_until IS NULL OR a.locked_until < $1) AND a.queue IN (%s)
			ORDER BY (a.queue = $%d) DESC, a.id
			LIMIT $%d
			FOR UPDATE OF a SKIP LOCKED
		),
		claimed AS (
			UPDATE activities a
			SET locked_until = $2, worker = $3, heartbeat_at = NULL, heartbeat_details = NULL
			FROM due
			WHERE a.id = due.id
			RETURNING a.id, a.activity_id, a.instance_id, a.execution_id, a.queue,
				a.event_type, a.timestamp, a.schedule_event_id, a.visible_at
		)
		SELECT c.id, c.activity_id, c.instance_id, c.execution_id, c.queue,
			c.event_type, c.timestamp, c.schedule_event_id, at.data, c.visible_at
		FROM claimed c
		LEFT JOIN attributes at ON at.event_id = c.activity_id AND at.instance_id = c.instance_id AND at.execution_id = c.execution_id
		ORDER BY c.id`, queuePH, systemIdx, limitIdx)

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("claiming activity tasks: %w", err)
	}

	tasks := make([]*backend.ActivityTask, 0, limit)
	for rows.Next() {
		var id int64
		var instanceID, executionID, queue string
		var attributes []byte
		event := &history.Event{}

		if err := rows.Scan(
			&id, &event.ID, &instanceID, &executionID, &queue, &event.Type,
			&event.Timestamp, &event.ScheduleEventID, &attributes, &event.VisibleAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning activity task: %w", err)
		}

		a, err := history.DeserializeAttributes(event.Type, attributes)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("deserializing attributes: %w", err)
		}
		event.Attributes = a

		tasks = append(tasks, &backend.ActivityTask{
			ID:               event.ID,
			ActivityID:       event.ID,
			Queue:            workflow.Queue(queue),
			WorkflowInstance: core.NewWorkflowInstance(instanceID, executionID),
			Event:            event,
			ScheduledAt:      event.Timestamp,
		})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return tasks, nil
}

func (pb *postgresBackend) getActivityTaskSingle(ctx context.Context, queues []workflow.Queue) (*backend.ActivityTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if len(queues) == 0 {
		return nil, errors.New("no queues provided")
	}
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Lock next activity
	now := time.Now()

	args := make([]interface{}, 0, len(queues)+1)
	args = append(args, now)

	for _, q := range queues {
		args = append(args, string(q))
	}
	systemIdx := len(args) + 1
	args = append(args, string(core.QueueSystem))

	res := tx.QueryRowContext(
		ctx,
		fmt.Sprintf(`SELECT a.id, a.activity_id, a.instance_id, a.execution_id, a.queue,
			a.event_type, a.timestamp, a.schedule_event_id, at.data, a.visible_at
			FROM activities a
			JOIN attributes at ON at.event_id = a.activity_id AND at.instance_id = a.instance_id AND at.execution_id = a.execution_id
			WHERE (a.locked_until IS NULL OR a.locked_until < $1) AND a.queue IN (%s)
			ORDER BY (a.queue = $%d) DESC, a.id
			LIMIT 1
			FOR UPDATE OF a SKIP LOCKED`, pgPlaceholders(2, len(queues)), systemIdx),
		args...,
	)

	var id int64
	var instanceID, executionID, queue string
	var attributes []byte
	event := &history.Event{}

	if err := res.Scan(
		&id, &event.ID, &instanceID, &executionID, &queue, &event.Type,
		&event.Timestamp, &event.ScheduleEventID, &attributes, &event.VisibleAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}

		return nil, fmt.Errorf("finding activity task to lock: %w", err)
	}

	a, err := history.DeserializeAttributes(event.Type, attributes)
	if err != nil {
		return nil, fmt.Errorf("deserializing attributes: %w", err)
	}

	event.Attributes = a

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE activities
		 SET locked_until = $1, worker = $2, heartbeat_at = NULL, heartbeat_details = NULL
		 WHERE id = $3`,
		now.Add(pb.options.ActivityLockTimeout),
		pb.workerName,
		id,
	); err != nil {
		return nil, fmt.Errorf("locking activity: %w", err)
	}

	t := &backend.ActivityTask{
		ID:               event.ID,
		ActivityID:       event.ID,
		Queue:            workflow.Queue(queue),
		WorkflowInstance: core.NewWorkflowInstance(instanceID, executionID),
		Event:            event,
		ScheduledAt:      event.Timestamp,
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return t, nil
}

// CompleteActivityTask completes a activity task retrieved using GetActivityTask
func (pb *postgresBackend) CompleteActivityTask(ctx context.Context, task *backend.ActivityTask, result *history.Event) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Remove activity
	if res, err := tx.ExecContext(
		ctx,
		`DELETE FROM activities WHERE activity_id = $1 AND instance_id = $2 AND execution_id = $3 AND worker = $4 AND queue = $5`,
		task.ActivityID,
		task.WorkflowInstance.InstanceID,
		task.WorkflowInstance.ExecutionID,
		pb.workerName,
		task.Queue,
	); err != nil {
		return fmt.Errorf("completing activity: %w", err)
	} else {
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("checking for completed activity: %w", err)
		}

		if affected == 0 {
			return errors.New("could not find locked activity")
		}
	}

	// Insert new event generated during this workflow execution
	if err := insertPendingEvents(ctx, tx, task.WorkflowInstance, []*history.Event{result}); err != nil {
		return fmt.Errorf("inserting new events for completed activity: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

func (pb *postgresBackend) ExtendActivityTask(ctx context.Context, task *backend.ActivityTask) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	until := time.Now().Add(pb.options.ActivityLockTimeout)
	res, err := tx.ExecContext(
		ctx,
		`UPDATE activities SET locked_until = $1 WHERE activity_id = $2 AND worker = $3 AND locked_until IS NOT NULL`,
		until,
		task.ActivityID,
		pb.workerName,
	)
	if err != nil {
		return fmt.Errorf("extending activity lock: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("extending activity lock: %w", err)
	}
	if affected == 0 {
		return backend.ErrActivityLeaseLost
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

// RecordActivityHeartbeat stores the latest progress details and renews the
// activity's lease in one round-trip. It reports backend.ErrActivityLeaseLost
// when the row is no longer owned by this worker, so the activity can stop.
func (pb *postgresBackend) RecordActivityHeartbeat(ctx context.Context, task *backend.ActivityTask, details payload.Payload) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	until := time.Now().Add(pb.options.ActivityLockTimeout)

	res, err := pb.db.ExecContext(
		ctx,
		`UPDATE activities
		 SET heartbeat_at = CURRENT_TIMESTAMP, heartbeat_details = $1, locked_until = $2
		 WHERE activity_id = $3 AND worker = $4`,
		[]byte(details),
		until,
		task.ActivityID,
		pb.workerName,
	)
	if err != nil {
		return fmt.Errorf("recording activity heartbeat: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("recording activity heartbeat: %w", err)
	}

	if affected == 0 {
		return backend.ErrActivityLeaseLost
	}

	return nil
}

func scheduleActivity(ctx context.Context, tx *sql.Tx, queue workflow.Queue, instance *core.WorkflowInstance, event *history.Event) error {
	// Attributes are already persisted via the history, we do not need to add them again.
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO activities
			(activity_id, instance_id, execution_id, queue, event_type, timestamp, schedule_event_id, visible_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		event.ID,
		instance.InstanceID,
		instance.ExecutionID,
		string(queue),
		event.Type,
		event.Timestamp,
		event.ScheduleEventID,
		event.VisibleAt,
	)

	return err
}
