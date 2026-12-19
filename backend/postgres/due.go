package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

var (
	_ backend.WorkflowTaskDueReporter = (*postgresBackend)(nil)
	_ backend.ActivityTaskDueReporter = (*postgresBackend)(nil)
)

// NextWorkflowTaskDue implements backend.WorkflowTaskDueReporter. It returns the
// earliest future moment at which a claim on queues might succeed:
//
//   - a pending event becoming visible (timer scheduled, retry sleep),
//   - this worker's lease or sticky window on an instance ending, or
//   - another worker's lease ending, which makes the instance claimable again.
//
// Instances that are claimable right now are ignored: the caller has just polled,
// so an empty poll plus "due now" would only re-poll. A zero time means nothing
// is scheduled to become claimable.
func (pb *postgresBackend) NextWorkflowTaskDue(ctx context.Context, queues []workflow.Queue) (time.Time, error) {
	if len(queues) == 0 {
		return time.Time{}, nil
	}

	ctx, cancel := pb.qctx(ctx)
	defer cancel()

	now := time.Now()
	args := []any{
		core.WorkflowInstanceStateActive, // $1
		now,                              // $2
		pb.workerName,                    // $3
	}
	for _, q := range queues {
		args = append(args, string(q))
	}

	// GREATEST ignores NULLs, but every branch is COALESCEd to $2 so a NULL
	// sticky/locked window or an all-visible event set can never hide the others.
	// The outer filter keeps only strictly future times: work due now was already
	// attempted by the empty poll that triggered this query.
	query := fmt.Sprintf(`WITH work AS (
			SELECT GREATEST(
					CASE WHEN i.sticky_until IS NOT NULL AND i.sticky_until > $2 AND i.worker IS DISTINCT FROM $3
						THEN i.sticky_until ELSE $2 END,
					CASE WHEN i.locked_until IS NOT NULL AND i.locked_until > $2
						THEN i.locked_until ELSE $2 END,
					CASE WHEN BOOL_OR(pe.visible_at IS NULL OR pe.visible_at <= $2)
						THEN $2 ELSE MIN(pe.visible_at) END
				) AS due_at
			FROM instances i
			JOIN pending_events pe
			  ON pe.instance_id = i.instance_id AND pe.execution_id = i.execution_id
			WHERE i.state = $1
			  AND i.completed_at IS NULL
			  AND i.queue IN (%s)
			GROUP BY i.id, i.sticky_until, i.locked_until, i.worker
		)
		SELECT MIN(due_at) FROM work WHERE due_at > $2`,
		pgPlaceholders(4, len(queues)))

	var due sql.NullTime
	if err := pb.db.QueryRowContext(ctx, query, args...).Scan(&due); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return time.Time{}, nil
		}

		return time.Time{}, fmt.Errorf("querying next workflow task due time: %w", err)
	}

	if !due.Valid {
		return time.Time{}, nil
	}

	return due.Time, nil
}

// NextActivityTaskDue implements backend.ActivityTaskDueReporter. Activity claims
// ignore visible_at (retry backoff is a workflow-side timer), so the only future
// moment a claim can succeed is when a lease expires - either this worker's own
// (a stuck activity) or a dead worker's.
func (pb *postgresBackend) NextActivityTaskDue(ctx context.Context, queues []workflow.Queue) (time.Time, error) {
	if len(queues) == 0 {
		return time.Time{}, nil
	}

	ctx, cancel := pb.qctx(ctx)
	defer cancel()

	now := time.Now()
	args := []any{now}
	for _, q := range queues {
		args = append(args, string(q))
	}

	query := fmt.Sprintf(
		`SELECT MIN(a.locked_until) FROM activities a
		 WHERE a.locked_until IS NOT NULL AND a.locked_until > $1 AND a.queue IN (%s)`,
		pgPlaceholders(2, len(queues)))

	var due sql.NullTime
	if err := pb.db.QueryRowContext(ctx, query, args...).Scan(&due); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return time.Time{}, nil
		}

		return time.Time{}, fmt.Errorf("querying next activity task due time: %w", err)
	}

	if !due.Valid {
		return time.Time{}, nil
	}

	return due.Time, nil
}
