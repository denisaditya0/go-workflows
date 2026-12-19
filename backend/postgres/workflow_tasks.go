package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/workflow"
)

func (pb *postgresBackend) PrepareWorkflowQueues(ctx context.Context, queues []workflow.Queue) error {
	return nil
}

// GetWorkflowTask returns a pending workflow task or nil if there are no pending workflow executions
func (pb *postgresBackend) GetWorkflowTask(ctx context.Context, queues []workflow.Queue) (*backend.WorkflowTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tasks, err := pb.GetWorkflowTasks(ctx, queues, 1)
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	return tasks[0], nil
}

// GetWorkflowTasks claims up to limit ready workflow tasks in a single transaction.
func (pb *postgresBackend) GetWorkflowTasks(ctx context.Context, queues []workflow.Queue, limit int) ([]*backend.WorkflowTask, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if limit <= 0 {
		return nil, nil
	}
	if limit == 1 {
		t, err := pb.getWorkflowTaskSingle(ctx, queues)
		if err != nil || t == nil {
			return nil, err
		}
		return []*backend.WorkflowTask{t}, nil
	}
	return pb.getWorkflowTasksBatch(ctx, queues, limit)
}

// instanceKey builds a map key for an (instance_id, execution_id) pair.
func instanceKey(instanceID, executionID string) string {
	return instanceID + "\x00" + executionID
}

func (pb *postgresBackend) getWorkflowTasksBatch(ctx context.Context, queues []workflow.Queue, limit int) ([]*backend.WorkflowTask, error) {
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
	rescueEnabled := pb.options.MaxWorkflowTaskAttempts > 0

	args := []any{
		core.WorkflowInstanceStateActive, // $1 state
		now,                              // $2 event visible_at
		now,                              // $3 locked_until compare
		now,                              // $4 sticky_until compare
		pb.workerName,                    // $5 worker
	}
	for _, q := range queues {
		args = append(args, string(q))
	}
	systemIdx := len(args) + 1
	args = append(args, string(core.QueueSystem))
	queuePH := pgPlaceholders(6, len(queues))
	limitIdx := len(args) + 1
	args = append(args, limit)
	rescueIdx := len(args) + 1
	args = append(args, rescueEnabled)
	lockIdx := len(args) + 1
	args = append(args, now.Add(pb.options.WorkflowLockTimeout))

	claimQuery := fmt.Sprintf(`WITH due AS (
			SELECT i.id
			FROM instances i
			WHERE i.state = $1 AND i.completed_at IS NULL
				AND (i.locked_until IS NULL OR i.locked_until < $3)
				AND (i.sticky_until IS NULL OR i.sticky_until < $4 OR i.worker = $5)
				AND i.queue IN (%s)
				AND EXISTS (
					SELECT 1 FROM pending_events pe
					WHERE pe.instance_id = i.instance_id
					  AND pe.execution_id = i.execution_id
					  AND (pe.visible_at IS NULL OR pe.visible_at <= $2)
				)
			ORDER BY (i.queue = $%d) DESC, i.id
			LIMIT $%d
			FOR UPDATE OF i SKIP LOCKED
		)
		UPDATE instances i
		SET locked_until = $%d,
			worker = $5,
			task_rescue_count = task_rescue_count + CASE WHEN $%d AND i.locked_until IS NOT NULL THEN 1 ELSE 0 END
		FROM due
		WHERE i.id = due.id
		RETURNING i.id, i.queue, i.instance_id, i.execution_id, i.parent_instance_id, i.parent_execution_id,
			i.parent_schedule_event_id, i.metadata, i.sticky_until, i.task_rescue_count`,
		queuePH, systemIdx, limitIdx, lockIdx, rescueIdx)

	type claimedInstance struct {
		id                int
		queue             string
		instanceID        string
		executionID       string
		parentInstanceID  sql.NullString
		parentExecutionID sql.NullString
		parentEventID     sql.NullInt64
		metadataJSON      sql.NullString
		stickyUntil       sql.NullTime
		rescueCount       int
	}

	rows, err := tx.QueryContext(ctx, claimQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("claiming workflow tasks: %w", err)
	}

	var claimed []*claimedInstance
	for rows.Next() {
		c := &claimedInstance{}
		if err := rows.Scan(
			&c.id, &c.queue, &c.instanceID, &c.executionID, &c.parentInstanceID, &c.parentExecutionID,
			&c.parentEventID, &c.metadataJSON, &c.stickyUntil, &c.rescueCount,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scanning claimed instance: %w", err)
		}
		claimed = append(claimed, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if len(claimed) == 0 {
		return nil, nil
	}

	// Pair placeholders for the claimed (instance_id, execution_id) set.
	pairPlaceholders := func(startIdx int) (string, []any) {
		placeholders := make([]string, len(claimed))
		pairArgs := make([]any, 0, len(claimed)*2)
		for i, c := range claimed {
			s := startIdx + i*2
			placeholders[i] = fmt.Sprintf("($%d, $%d)", s, s+1)
			pairArgs = append(pairArgs, c.instanceID, c.executionID)
		}
		return strings.Join(placeholders, ", "), pairArgs
	}

	// Fetch visible pending events for the claimed instances in one query,
	// capped per instance so a burst of signals cannot build one unbounded task.
	// Anything over the cap stays pending and is claimed by the next task.
	pairStart := 2
	eventArgs := []any{now}
	limitClause := ""
	if limit := pb.options.MaxPendingEventsPerTask; limit > 0 {
		eventArgs = append(eventArgs, limit)
		pairStart = 3
		limitClause = "WHERE pe.rn <= $2"
	}

	pairPH, pairArgs := pairPlaceholders(pairStart)
	eventArgs = append(eventArgs, pairArgs...)

	eventsQuery := fmt.Sprintf(`SELECT pe.instance_id, pe.execution_id, pe.event_id, pe.sequence_id, pe.event_type, pe.timestamp, pe.schedule_event_id, a.data, pe.visible_at
			FROM (
				SELECT pe.*, ROW_NUMBER() OVER (PARTITION BY pe.instance_id, pe.execution_id ORDER BY pe.id) AS rn
				FROM pending_events pe
				WHERE (pe.instance_id, pe.execution_id) IN (%s)
				  AND (pe.visible_at IS NULL OR pe.visible_at <= $1)
			) pe
			LEFT JOIN attributes a ON pe.instance_id = a.instance_id AND pe.execution_id = a.execution_id AND pe.event_id = a.event_id
			%s
			ORDER BY pe.id`, pairPH, limitClause)

	evRows, err := tx.QueryContext(ctx, eventsQuery, eventArgs...)
	if err != nil {
		return nil, fmt.Errorf("fetching workflow task events: %w", err)
	}

	eventsByInstance := make(map[string][]*history.Event, len(claimed))
	for evRows.Next() {
		var instanceID, executionID string
		var attributes []byte
		ev := &history.Event{}
		if err := evRows.Scan(
			&instanceID, &executionID, &ev.ID, &ev.SequenceID, &ev.Type,
			&ev.Timestamp, &ev.ScheduleEventID, &attributes, &ev.VisibleAt,
		); err != nil {
			evRows.Close()
			return nil, fmt.Errorf("scanning workflow task event: %w", err)
		}
		a, err := history.DeserializeAttributes(ev.Type, attributes)
		if err != nil {
			evRows.Close()
			return nil, fmt.Errorf("deserializing attributes: %w", err)
		}
		ev.Attributes = a
		key := instanceKey(instanceID, executionID)
		eventsByInstance[key] = append(eventsByInstance[key], ev)
	}
	if err := evRows.Err(); err != nil {
		evRows.Close()
		return nil, err
	}
	evRows.Close()

	// Fetch the latest sequence id per claimed instance in one query.
	pairPH2, pairArgs2 := pairPlaceholders(1)
	seqQuery := fmt.Sprintf(`SELECT instance_id, execution_id, MAX(sequence_id)
			FROM history
			WHERE (instance_id, execution_id) IN (%s)
			GROUP BY instance_id, execution_id`, pairPH2)
	seqRows, err := tx.QueryContext(ctx, seqQuery, pairArgs2...)
	if err != nil {
		return nil, fmt.Errorf("fetching last sequence ids: %w", err)
	}

	lastSequence := make(map[string]int64, len(claimed))
	for seqRows.Next() {
		var instanceID, executionID string
		var seq int64
		if err := seqRows.Scan(&instanceID, &executionID, &seq); err != nil {
			seqRows.Close()
			return nil, fmt.Errorf("scanning last sequence id: %w", err)
		}
		lastSequence[instanceKey(instanceID, executionID)] = seq
	}
	if err := seqRows.Err(); err != nil {
		seqRows.Close()
		return nil, err
	}
	seqRows.Close()

	// Prefetch the promoted input/result/error columns for the claimed instances
	// whose events reference them — in one query instead of the per-event SELECTs
	// the injection loop below would otherwise issue inside this open transaction
	// (up to two round-trips per task, scaling with batch size).
	needPromoted := make(map[string]bool)
	for key, evs := range eventsByInstance {
		for _, ev := range evs {
			switch ev.Type {
			case history.EventType_WorkflowExecutionStarted, history.EventType_WorkflowExecutionFinished:
				needPromoted[key] = true
			}
		}
	}
	var promotedKeys [][2]string
	for _, c := range claimed {
		if needPromoted[instanceKey(c.instanceID, c.executionID)] {
			promotedKeys = append(promotedKeys, [2]string{c.instanceID, c.executionID})
		}
	}
	promoted, err := loadPromotedColumns(ctx, tx, promotedKeys)
	if err != nil {
		return nil, err
	}

	tasks := make([]*backend.WorkflowTask, 0, len(claimed))
	for _, c := range claimed {
		key := instanceKey(c.instanceID, c.executionID)
		events := eventsByInstance[key]
		if len(events) == 0 {
			// Defensive: the EXISTS filter should guarantee events. If they vanished,
			// release the lock instead of holding it until the lease expires.
			if _, err := tx.ExecContext(ctx, "UPDATE instances SET locked_until = NULL WHERE id = $1", c.id); err != nil {
				return nil, err
			}
			continue
		}

		var wfi *workflow.Instance
		if c.parentInstanceID.Valid && c.parentExecutionID.Valid && c.parentEventID.Valid {
			wfi = core.NewSubWorkflowInstance(c.instanceID, c.executionID, core.NewWorkflowInstance(c.parentInstanceID.String, c.parentExecutionID.String), c.parentEventID.Int64)
		} else {
			wfi = core.NewWorkflowInstance(c.instanceID, c.executionID)
		}

		var md *metadata.WorkflowMetadata
		if c.metadataJSON.Valid {
			if err := json.Unmarshal([]byte(c.metadataJSON.String), &md); err != nil {
				return nil, fmt.Errorf("parsing workflow metadata: %w", err)
			}
		}

		t := &backend.WorkflowTask{
			ID:                    wfi.InstanceID,
			WorkflowInstance:      wfi,
			WorkflowInstanceState: core.WorkflowInstanceStateActive,
			Metadata:              md,
			NewEvents:             events,
			Queue:                 workflow.Queue(c.queue),
		}

		if pb.options.MaxWorkflowTaskAttempts > 0 && c.rescueCount >= pb.options.MaxWorkflowTaskAttempts {
			t.Quarantined = true
		}

		pc := promoted[key]
		for _, ev := range t.NewEvents {
			if err := pc.inject(ev); err != nil {
				return nil, err
			}
		}

		t.LastSequenceID = lastSequence[key]
		tasks = append(tasks, t)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return tasks, nil
}

func (pb *postgresBackend) getWorkflowTaskSingle(ctx context.Context, queues []workflow.Queue) (*backend.WorkflowTask, error) {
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
	args := []any{
		core.WorkflowInstanceStateActive, // state
		now,                              // event.visible_at
		now,                              // locked_until
		now,                              // sticky_until
		pb.workerName,                    // worker
	}

	for _, q := range queues {
		args = append(args, string(q))
	}

	systemIdx := len(args) + 1
	args = append(args, string(core.QueueSystem))

	// Lock next workflow task by finding an unlocked instance with new events to process.
	row := tx.QueryRowContext(
		ctx,
		fmt.Sprintf(`SELECT i.id, i.queue, i.instance_id, i.execution_id, i.parent_instance_id, i.parent_execution_id, i.parent_schedule_event_id, i.metadata, i.sticky_until, i.locked_until
			FROM instances i
			INNER JOIN pending_events pe ON i.instance_id = pe.instance_id AND i.execution_id = pe.execution_id
			WHERE
				i.state = $1 AND i.completed_at IS NULL
				AND (pe.visible_at IS NULL OR pe.visible_at <= $2)
				AND (i.locked_until IS NULL OR i.locked_until < $3)
				AND (i.sticky_until IS NULL OR i.sticky_until < $4 OR i.worker = $5)
				AND (i.queue in (%s))
			ORDER BY (i.queue = $%d) DESC, i.id
			LIMIT 1
			FOR UPDATE OF i SKIP LOCKED`, pgPlaceholders(6, len(queues)), systemIdx),
		args...,
	)

	var id int
	var queue, instanceID, executionID string
	var parentInstanceID, parentExecutionID sql.NullString
	var parentEventID sql.NullInt64
	var metadataJson sql.NullString
	var stickyUntil sql.NullTime
	var lockedUntil sql.NullTime
	if err := row.Scan(&id, &queue, &instanceID, &executionID, &parentInstanceID, &parentExecutionID, &parentEventID, &metadataJson, &stickyUntil, &lockedUntil); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}

		return nil, fmt.Errorf("scanning workflow instance: %w", err)
	}

	// A selected row with a non-NULL locked_until has an expired lease (the SELECT only
	// matches NULL or expired locks): the previous claim never completed, so this claim is
	// a rescue. Count it only when quarantining is enabled, and atomically read back the
	// running total to decide whether this instance has now exhausted its attempts.
	increment := 0
	if pb.options.MaxWorkflowTaskAttempts > 0 && lockedUntil.Valid {
		increment = 1
	}

	var newRescueCount int
	if err := tx.QueryRowContext(
		ctx,
		`UPDATE instances
			SET locked_until = $1, worker = $2, task_rescue_count = task_rescue_count + $3
			WHERE id = $4
			RETURNING task_rescue_count`,
		now.Add(pb.options.WorkflowLockTimeout),
		pb.workerName,
		increment,
		id,
	).Scan(&newRescueCount); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("locking workflow instance: %w", err)
	}

	var wfi *workflow.Instance
	if parentInstanceID.Valid && parentExecutionID.Valid && parentEventID.Valid {
		wfi = core.NewSubWorkflowInstance(instanceID, executionID, core.NewWorkflowInstance(parentInstanceID.String, parentExecutionID.String), parentEventID.Int64)
	} else {
		wfi = core.NewWorkflowInstance(instanceID, executionID)
	}

	var metadata *metadata.WorkflowMetadata
	if metadataJson.Valid {
		if err := json.Unmarshal([]byte(metadataJson.String), &metadata); err != nil {
			return nil, fmt.Errorf("parsing workflow metadata: %w", err)
		}
	}

	t := &backend.WorkflowTask{
		ID:                    wfi.InstanceID,
		WorkflowInstance:      wfi,
		WorkflowInstanceState: core.WorkflowInstanceStateActive,
		Metadata:              metadata,
		NewEvents:             []*history.Event{},
		Queue:                 workflow.Queue(queue),
	}

	// If this instance has been rescued (lease expired) too many times, hand the task
	// to the worker already flagged for quarantine. The worker fails it without running
	// the workflow code, which breaks hard-crash loops that never return an error.
	if pb.options.MaxWorkflowTaskAttempts > 0 && newRescueCount >= pb.options.MaxWorkflowTaskAttempts {
		t.Quarantined = true
	}

	// Get new events, capped so a signal burst cannot make one unbounded task.
	eventsQuery := "SELECT pe.event_id, pe.sequence_id, pe.event_type, pe.timestamp, pe.schedule_event_id, a.data, pe.visible_at FROM pending_events pe LEFT JOIN attributes a ON pe.instance_id = a.instance_id AND pe.execution_id = a.execution_id AND pe.event_id = a.event_id WHERE pe.instance_id = $1 AND pe.execution_id = $2 AND (pe.visible_at IS NULL OR pe.visible_at <= $3) ORDER BY pe.id"
	eventsArgs := []any{instanceID, executionID, now}
	if limit := pb.options.MaxPendingEventsPerTask; limit > 0 {
		eventsQuery += " LIMIT $4"
		eventsArgs = append(eventsArgs, limit)
	}

	events, err := tx.QueryContext(ctx, eventsQuery, eventsArgs...)
	if err != nil {
		return nil, fmt.Errorf("getting new events: %w", err)
	}

	defer events.Close()

	for events.Next() {
		var attributes []byte

		historyEvent := &history.Event{}

		if err := events.Scan(
			&historyEvent.ID,
			&historyEvent.SequenceID,
			&historyEvent.Type,
			&historyEvent.Timestamp,
			&historyEvent.ScheduleEventID,
			&attributes,
			&historyEvent.VisibleAt,
		); err != nil {
			return nil, fmt.Errorf("scanning event: %w", err)
		}

		a, err := history.DeserializeAttributes(historyEvent.Type, attributes)
		if err != nil {
			return nil, fmt.Errorf("deserializing attributes: %w", err)
		}

		historyEvent.Attributes = a

		t.NewEvents = append(t.NewEvents, historyEvent)
	}

	if events.Err() != nil {
		return nil, events.Err()
	}
	// Close the result set before issuing further queries on this tx.
	events.Close()

	// Inject promoted input/result onto the start/finished events after the result set is closed.
	for _, ev := range t.NewEvents {
		if err := injectPromotedInput(ctx, tx, instanceID, executionID, ev); err != nil {
			return nil, err
		}
		if err := injectPromotedResult(ctx, tx, instanceID, executionID, ev); err != nil {
			return nil, err
		}
	}

	// Return if there aren't any new events
	if len(t.NewEvents) == 0 {
		return nil, nil
	}

	// Get most recent sequence id
	var lastSequenceID sql.NullInt64
	row = tx.QueryRowContext(ctx, "SELECT MAX(sequence_id) FROM history WHERE instance_id = $1 AND execution_id = $2", instanceID, executionID)
	if err := row.Scan(
		&lastSequenceID,
	); err != nil {
		if err != sql.ErrNoRows {
			return nil, fmt.Errorf("getting most recent sequence id: %w", err)
		}
	}

	if lastSequenceID.Valid {
		t.LastSequenceID = lastSequenceID.Int64
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return t, nil
}

// CompleteWorkflowTask completes a workflow task retrieved using GetWorkflowTask
//
// This checkpoints the execution. events are new events from the last workflow execution
// which will be added to the workflow instance history. workflowEvents are new events for the
// completed or other workflow instances.
func (pb *postgresBackend) CompleteWorkflowTask(
	ctx context.Context,
	task *backend.WorkflowTask,
	state core.WorkflowInstanceState,
	executedEvents, activityEvents, timerEvents []*history.Event,
	workflowEvents []*history.WorkflowEvent,
) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	instance := task.WorkflowInstance

	// Unlock instance, but keep it sticky to the current worker
	var completedAt *time.Time
	if state == core.WorkflowInstanceStateContinuedAsNew || state == core.WorkflowInstanceStateFinished {
		t := time.Now()
		completedAt = &t
	}

	// On terminal completion, promote the final result/error onto the instance row for
	// cheap reads (Phase 1: keep-duplicate; history still carries them). ContinueAsNew
	// is intentionally skipped — it did not return a result to a caller.
	var resultJSON, errorJSON []byte
	if state == core.WorkflowInstanceStateFinished {
		for _, e := range executedEvents {
			if e.Type == history.EventType_WorkflowExecutionFinished {
				a := e.Attributes.(*history.ExecutionCompletedAttributes)
				resultJSON = a.Result
				if a.Error != nil {
					if b, err := json.Marshal(a.Error); err == nil {
						errorJSON = b
					}
				}
				break
			}
		}
	}

	res, err := tx.ExecContext(
		ctx,
		`UPDATE instances SET locked_until = NULL, sticky_until = $1, completed_at = $2, state = $3, result = COALESCE($7, result), error = COALESCE($8, error), task_failure_count = CASE WHEN $9 THEN task_failure_count ELSE 0 END, task_rescue_count = CASE WHEN $9 THEN task_rescue_count ELSE 0 END, quarantined = quarantined OR $9 WHERE instance_id = $4 AND execution_id = $5 AND worker = $6 AND locked_until IS NOT NULL AND state = $10`,
		time.Now().Add(pb.options.StickyTimeout),
		completedAt,
		state,
		instance.InstanceID,
		instance.ExecutionID,
		pb.workerName,
		resultJSON,
		errorJSON,
		task.Quarantined,
		int(core.WorkflowInstanceStateActive),
	)
	if err != nil {
		return fmt.Errorf("unlocking instance: %w", err)
	}

	changedRows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("checking for unlocked workflow instances: %w", err)
	} else if changedRows != 1 {
		return errors.New("could not find workflow instance to unlock")
	}

	// Remove handled events from task
	if len(executedEvents) > 0 {
		args := make([]interface{}, 0, len(executedEvents)+2)
		args = append(args, instance.InstanceID, instance.ExecutionID)
		for _, e := range executedEvents {
			args = append(args, e.ID)
		}

		if _, err := tx.ExecContext(
			ctx,
			fmt.Sprintf(`DELETE FROM pending_events WHERE instance_id = $1 AND execution_id = $2 AND event_id IN (%s)`, pgPlaceholders(3, len(executedEvents))),
			args...,
		); err != nil {
			return fmt.Errorf("deleting handled new events: %w", err)
		}
	}

	// A terminal task is never scheduled again: discard any pending events that were not
	// executed (e.g. signals that arrived during the task, or a quarantined instance's
	// queued work) and their attribute blobs, plus any scheduled activities. Without this,
	// a quarantined instance would leave orphaned rows (and runnable activities) behind.
	if state == core.WorkflowInstanceStateFinished || state == core.WorkflowInstanceStateContinuedAsNew {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM attributes a
			USING pending_events pe
			WHERE a.event_id = pe.event_id
			  AND a.instance_id = pe.instance_id
			  AND a.execution_id = pe.execution_id
			  AND pe.instance_id = $1 AND pe.execution_id = $2`,
			instance.InstanceID, instance.ExecutionID,
		); err != nil {
			return fmt.Errorf("cleaning pending event attributes: %w", err)
		}

		if _, err := tx.ExecContext(ctx,
			"DELETE FROM pending_events WHERE instance_id = $1 AND execution_id = $2",
			instance.InstanceID, instance.ExecutionID,
		); err != nil {
			return fmt.Errorf("cleaning pending events: %w", err)
		}

		if _, err := tx.ExecContext(ctx,
			"DELETE FROM activities WHERE instance_id = $1 AND execution_id = $2",
			instance.InstanceID, instance.ExecutionID,
		); err != nil {
			return fmt.Errorf("cleaning activities: %w", err)
		}
	}

	// Insert new events generated during this workflow execution to the history. The
	// terminal result/error now live in the instances.result/error columns, so strip
	// them from the WorkflowExecutionFinished blob to avoid duplication (no-op for other
	// events; SubWorkflowCompleted/Failed to the parent are left intact).
	historyToInsert := make([]*history.Event, len(executedEvents))
	for i, e := range executedEvents {
		historyToInsert[i] = stripFinishedResult(e)
	}
	if err := insertHistoryEvents(ctx, tx, instance, historyToInsert); err != nil {
		return fmt.Errorf("inserting new history events: %w", err)
	}

	// Schedule activities
	for _, e := range activityEvents {
		a := e.Attributes.(*history.ActivityScheduledAttributes)
		queue := a.Queue
		if queue == "" {
			// Default to workflow queue
			queue = task.Queue
		}

		if err := scheduleActivity(ctx, tx, queue, instance, e); err != nil {
			return fmt.Errorf("scheduling activity: %w", err)
		}
	}

	// Timer events
	if err := insertPendingEvents(ctx, tx, instance, timerEvents); err != nil {
		return fmt.Errorf("scheduling timers: %w", err)
	}

	for _, event := range executedEvents {
		switch event.Type {
		case history.EventType_TimerCanceled:
			if err := removeFutureEvent(ctx, tx, instance, event.ScheduleEventID); err != nil {
				return fmt.Errorf("removing future event: %w", err)
			}
		}
	}

	// Insert new workflow events
	groupedEvents := history.EventsByWorkflowInstance(workflowEvents)

	for targetInstance, events := range groupedEvents {
		// Are we creating a new sub-workflow instance?
		m := events[0]
		if m.HistoryEvent.Type == history.EventType_WorkflowExecutionStarted {
			a := m.HistoryEvent.Attributes.(*history.ExecutionStartedAttributes)

			queue := a.Queue
			if queue == "" {
				queue = task.Queue
			}

			subInputJson, err := json.Marshal(a.Inputs)
			if err != nil {
				return fmt.Errorf("marshaling sub-workflow input: %w", err)
			}

			// If the started instance has the SAME instance_id as the one we're
			// completing, this is a ContinueAsNew continuation (not a sub-workflow,
			// which would have a different instance_id). Record the predecessor's
			// execution_id as the backward lineage pointer. Distinct from parent_*
			// (the sub-workflow relationship), so a continued sub-workflow gets both.
			var previousExecutionID string
			if m.WorkflowInstance.InstanceID == instance.InstanceID {
				previousExecutionID = instance.ExecutionID
			}

			// Create new instance
			if err := createInstance(ctx, tx, queue, m.WorkflowInstance, a.Metadata, a.Name, subInputJson, previousExecutionID); err != nil {
				if errors.Is(err, backend.ErrInstanceAlreadyExists) {
					if err := insertPendingEvents(ctx, tx, instance, []*history.Event{
						history.NewPendingEvent(time.Now(), history.EventType_SubWorkflowFailed, &history.SubWorkflowFailedAttributes{
							Error: workflowerrors.FromError(backend.ErrInstanceAlreadyExists),
						}, history.ScheduleEventID(m.WorkflowInstance.ParentEventID)),
					}); err != nil {
						return fmt.Errorf("inserting sub-workflow failed event: %w", err)
					}

					continue
				}

				return fmt.Errorf("creating sub-workflow instance: %w", err)
			}
		}

		// Insert pending events for target instance. Inputs for a started instance are
		// stored in the instances.input column, so strip them from the blob to avoid
		// duplication (no-op for non-start events).
		historyEvents := []*history.Event{}
		for _, m := range events {
			historyEvents = append(historyEvents, stripStartInputs(m.HistoryEvent))
		}
		if err := insertPendingEvents(ctx, tx, &targetInstance, historyEvents); err != nil {
			return fmt.Errorf("inserting messages: %w", err)
		}
	}

	if pb.options.RemoveContinuedAsNewInstances && state == core.WorkflowInstanceStateContinuedAsNew {
		if err := pb.removeWorkflowInstance(ctx, instance, tx); err != nil {
			return fmt.Errorf("removing old instance: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing complete workflow transaction: %w", err)
	}

	return nil
}

func (pb *postgresBackend) ExtendWorkflowTask(ctx context.Context, task *backend.WorkflowTask) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	until := time.Now().Add(pb.options.WorkflowLockTimeout)
	res, err := tx.ExecContext(
		ctx,
		`UPDATE instances SET locked_until = $1 WHERE instance_id = $2 AND execution_id = $3 AND worker = $4 AND state = $5 AND locked_until IS NOT NULL`,
		until,
		task.WorkflowInstance.InstanceID,
		task.WorkflowInstance.ExecutionID,
		pb.workerName,
		int(core.WorkflowInstanceStateActive),
	)
	if err != nil {
		return fmt.Errorf("extending workflow task lock: %w", err)
	}

	if rowsAffected, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("determining if workflow task was extended: %w", err)
	} else if rowsAffected == 0 {
		return errors.New("could not extend workflow task")
	}

	return tx.Commit()
}
