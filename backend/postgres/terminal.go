package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/workflow"
)

// GetWorkflowInstanceTerminalEvent implements backend.WorkflowTerminalEventReader. It
// reads only the most recent terminal event instead of the whole history.
func (pb *postgresBackend) GetWorkflowInstanceTerminalEvent(ctx context.Context, instance *workflow.Instance) (*history.Event, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	row := tx.QueryRowContext(ctx, `
		SELECT h.event_id, h.sequence_id, h.event_type, h.timestamp, h.schedule_event_id, a.data, h.visible_at
		FROM history h
		JOIN attributes a ON h.event_id = a.event_id AND a.instance_id = h.instance_id AND a.execution_id = h.execution_id
		WHERE h.instance_id = $1 AND h.execution_id = $2
		  AND h.event_type IN ($3, $4, $5, $6)
		ORDER BY h.sequence_id DESC
		LIMIT 1`,
		instance.InstanceID,
		instance.ExecutionID,
		int(history.EventType_WorkflowExecutionFinished),
		int(history.EventType_WorkflowExecutionContinuedAsNew),
		int(history.EventType_WorkflowExecutionTerminated),
		int(history.EventType_WorkflowExecutionCanceled),
	)

	event := &history.Event{}
	var attributes []byte
	if err := row.Scan(
		&event.ID,
		&event.SequenceID,
		&event.Type,
		&event.Timestamp,
		&event.ScheduleEventID,
		&attributes,
		&event.VisibleAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting terminal event: %w", err)
	}

	a, err := history.DeserializeAttributes(event.Type, attributes)
	if err != nil {
		return nil, fmt.Errorf("deserializing attributes: %w", err)
	}
	event.Attributes = a

	// The stored Finished blob has its result/error stripped; restore them from the
	// promoted columns so this matches a full history read.
	if err := injectPromotedResult(ctx, tx, instance.InstanceID, instance.ExecutionID, event); err != nil {
		return nil, err
	}

	return event, nil
}
