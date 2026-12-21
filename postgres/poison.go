package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

// RecordWorkflowTaskFailure implements engine.WorkflowTaskFailureRecorder. It
// atomically increments the instance's consecutive task-failure count and reports
// whether the configured threshold has been reached.
func (pb *postgresBackend) RecordWorkflowTaskFailure(ctx context.Context, task *engine.WorkflowTask) (bool, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	maxAttempts := pb.options.MaxWorkflowTaskAttempts
	if maxAttempts <= 0 {
		return false, nil
	}

	var count int
	err := pb.db.QueryRowContext(
		ctx,
		`UPDATE instances
		    SET task_failure_count = task_failure_count + 1
		  WHERE instance_id = $1 AND execution_id = $2 AND state = $3
		  RETURNING task_failure_count`,
		task.WorkflowInstance.InstanceID,
		task.WorkflowInstance.ExecutionID,
		int(core.WorkflowInstanceStateActive),
	).Scan(&count)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Instance is no longer active (finished/canceled) — nothing to record.
			return false, nil
		}
		return false, err
	}

	return count >= maxAttempts, nil
}
