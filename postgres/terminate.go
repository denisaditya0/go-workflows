package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
)

// TerminateWorkflowInstance implements engine.WorkflowTerminator. It force-stops an
// active instance without running workflow code: it appends the terminal event to
// history, discards queued work, and marks the instance finished. Terminating an
// already-terminated (or otherwise terminal) instance is a no-op.
func (pb *postgresBackend) TerminateWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var (
		state             int
		parentInstanceID  sql.NullString
		parentExecutionID sql.NullString
		parentEventID     sql.NullInt64
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT state, parent_instance_id, parent_execution_id, parent_schedule_event_id
		 FROM instances WHERE instance_id = $1 AND execution_id = $2 FOR UPDATE`,
		instance.InstanceID, instance.ExecutionID,
	).Scan(&state, &parentInstanceID, &parentExecutionID, &parentEventID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return engine.ErrInstanceNotFound
		}
		return err
	}

	// Idempotent: an already-terminal instance is left as-is.
	if core.WorkflowInstanceState(state) != core.WorkflowInstanceStateActive {
		return tx.Commit()
	}

	// Append the terminal event to history at the next sequence id.
	var lastSeq sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		"SELECT MAX(sequence_id) FROM history WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&lastSeq); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var seq int64
	if lastSeq.Valid {
		seq = lastSeq.Int64
	}

	terminal := history.NewHistoryEvent(seq+1, time.Now(), event.Type, event.Attributes)
	if err := insertHistoryEvents(ctx, tx, instance, []*history.Event{terminal}); err != nil {
		return err
	}

	// Discard queued work: drop pending events and their attribute blobs. Attribute
	// rows for already-committed history events are kept.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM attributes a
		USING pending_events pe
		WHERE a.event_id = pe.event_id
		  AND a.instance_id = pe.instance_id
		  AND a.execution_id = pe.execution_id
		  AND pe.instance_id = $1 AND pe.execution_id = $2`,
		instance.InstanceID, instance.ExecutionID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		"DELETE FROM pending_events WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	); err != nil {
		return err
	}

	// Discard scheduled activities too so nothing queued for this instance runs.
	if _, err := tx.ExecContext(ctx,
		"DELETE FROM activities WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	); err != nil {
		return err
	}

	// Promoted error column so the instance reads as failed in diag.
	termErr, err := json.Marshal(workflowerrors.FromError(errors.New("workflow terminated")))
	if err != nil {
		termErr = nil
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE instances
		   SET state = $1, completed_at = $2, locked_until = NULL, sticky_until = NULL, error = $3, worker = NULL
		 WHERE instance_id = $4 AND execution_id = $5`,
		int(core.WorkflowInstanceStateFinished), time.Now(), termErr,
		instance.InstanceID, instance.ExecutionID,
	); err != nil {
		return err
	}

	// If this is a sub-workflow, unblock its parent: the parent may be awaiting this
	// instance's result, so a termination must surface as a failure rather than
	// leaving the parent's future pending forever.
	if parentInstanceID.Valid && parentExecutionID.Valid && parentEventID.Valid {
		subFailed := history.NewPendingEvent(time.Now(), history.EventType_SubWorkflowFailed,
			&history.SubWorkflowFailedAttributes{
				Error: workflowerrors.FromError(errors.New("workflow terminated")),
			},
			history.ScheduleEventID(parentEventID.Int64))
		if _, err := insertEventForInstance(ctx, tx, parentInstanceID.String, parentExecutionID.String, subFailed); err != nil {
			if !errors.Is(err, engine.ErrInstanceNotFound) {
				return err
			}
		}
	}

	return tx.Commit()
}
