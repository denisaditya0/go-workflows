package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

func (pb *postgresBackend) GetStats(ctx context.Context) (*backend.Stats, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	s := &backend.Stats{}

	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to start transaction: %w", err)
	}
	defer tx.Rollback()

	// Get active instances
	row := tx.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM instances i WHERE i.completed_at IS NULL",
	)
	if err := row.Err(); err != nil {
		return nil, fmt.Errorf("failed to query active instances: %w", err)
	}

	var activeInstances int64
	if err := row.Scan(&activeInstances); err != nil {
		return nil, fmt.Errorf("failed to scan active instances: %w", err)
	}

	s.ActiveWorkflowInstances = activeInstances

	// Get workflow instances ready to be picked up. EXISTS keeps one pending event
	// from counting as one task: an instance with several visible events (signals,
	// timer plus signal) is still a single claimable task.
	now := time.Now()
	workflowRows, err := tx.QueryContext(
		ctx,
		`SELECT i.queue, COUNT(*)
			FROM instances i
			WHERE
				i.state = $1 AND i.completed_at IS NULL
				AND (i.locked_until IS NULL OR i.locked_until < $2)
				AND EXISTS (
					SELECT 1 FROM pending_events pe
					WHERE pe.instance_id = i.instance_id
					  AND pe.execution_id = i.execution_id
					  AND (pe.visible_at IS NULL OR pe.visible_at <= $2)
				)
			GROUP BY i.queue`,
		core.WorkflowInstanceStateActive,
		now, // event.visible_at and locked_until
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query active instances: %w", err)
	}
	defer workflowRows.Close()

	s.PendingWorkflowTasks = make(map[core.Queue]int64)

	for workflowRows.Next() {
		var queue string
		var pendingInstances int64
		if err := workflowRows.Scan(&queue, &pendingInstances); err != nil {
			return nil, fmt.Errorf("failed to scan active instances: %w", err)
		}

		s.PendingWorkflowTasks[workflow.Queue(queue)] = pendingInstances
	}

	if err := workflowRows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read active instances: %w", err)
	}

	// Get pending activities
	activityRows, err := tx.QueryContext(
		ctx,
		"SELECT queue, COUNT(*) FROM activities GROUP BY queue")
	if err != nil {
		return nil, fmt.Errorf("failed to query active activities: %w", err)
	}
	defer activityRows.Close()

	s.PendingActivityTasks = make(map[core.Queue]int64)

	for activityRows.Next() {
		var queue string
		var pendingActivities int64
		if err := activityRows.Scan(&queue, &pendingActivities); err != nil {
			return nil, fmt.Errorf("failed to scan active activities: %w", err)
		}

		s.PendingActivityTasks[workflow.Queue(queue)] = pendingActivities
	}

	if err := activityRows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read active activities: %w", err)
	}

	return s, nil
}
