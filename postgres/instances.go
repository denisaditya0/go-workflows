package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/jackc/pgx/v5/pgconn"
)

func (pb *postgresBackend) CreateWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return fmt.Errorf("starting transaction: %w", err)
	}
	defer tx.Rollback()

	a := event.Attributes.(*history.ExecutionStartedAttributes)

	inputJson, err := json.Marshal(a.Inputs)
	if err != nil {
		return fmt.Errorf("marshaling input: %w", err)
	}

	// Create workflow instance
	if _, err := createInstance(ctx, tx, a.Queue, instance, a.Metadata, a.Name, inputJson, ""); err != nil {
		return err
	}

	// Initial history is empty, store only new events. The inputs now live in the
	// instances.input column, so strip them from the attribute blob to avoid duplication.
	if err := insertPendingEvents(ctx, tx, instance, []*history.Event{stripStartInputs(event)}); err != nil {
		return fmt.Errorf("inserting new event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("creating workflow instance: %w", err)
	}

	return nil
}

func (pb *postgresBackend) RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := pb.removeWorkflowInstance(ctx, instance, tx); err != nil {
		return err
	}

	return tx.Commit()
}

func (pb *postgresBackend) removeWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, tx *sql.Tx) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	row := tx.QueryRowContext(ctx, "SELECT state FROM instances WHERE instance_id = $1 AND execution_id = $2 LIMIT 1", instance.InstanceID, instance.ExecutionID)
	var state core.WorkflowInstanceState
	if err := row.Scan(&state); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return engine.ErrInstanceNotFound
		}
		return err
	}

	if state == core.WorkflowInstanceStateActive {
		return engine.ErrInstanceNotFinished
	}

	// Delete the execution's rows from every table that keys on (instance_id, execution_id),
	// so no orphaned pending events or activities are left behind.
	if _, err := tx.ExecContext(ctx, "DELETE FROM instances WHERE instance_id = $1 AND execution_id = $2", instance.InstanceID, instance.ExecutionID); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM history WHERE instance_id = $1 AND execution_id = $2", instance.InstanceID, instance.ExecutionID); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM attributes WHERE instance_id = $1 AND execution_id = $2", instance.InstanceID, instance.ExecutionID); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM pending_events WHERE instance_id = $1 AND execution_id = $2", instance.InstanceID, instance.ExecutionID); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, "DELETE FROM activities WHERE instance_id = $1 AND execution_id = $2", instance.InstanceID, instance.ExecutionID); err != nil {
		return err
	}

	return nil
}

var _ engine.HistoryPager = (*postgresBackend)(nil)

func (pb *postgresBackend) RemoveWorkflowInstances(ctx context.Context, options ...engine.RemovalOption) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	ro := engine.DefaultRemovalOptions
	for _, opt := range options {
		opt(&ro)
	}

	batchSize := ro.BatchSize
	if batchSize <= 0 {
		batchSize = engine.DefaultRemovalOptions.BatchSize
	}

	// Keyset loop: select one bounded page, delete it, repeat. This keeps memory
	// bounded regardless of how many finished instances match.
	for {
		pairs, err := pb.selectFinishedInstancePairs(ctx, ro.FinishedBefore, batchSize)
		if err != nil {
			return err
		}
		if len(pairs) == 0 {
			return nil
		}
		if err := pb.deleteInstancePairs(ctx, pairs); err != nil {
			return err
		}
	}
}

type instancePair struct {
	instanceID  string
	executionID string
}

func (pb *postgresBackend) selectFinishedInstancePairs(ctx context.Context, before time.Time, limit int) ([]instancePair, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	rows, err := pb.db.QueryContext(ctx,
		"SELECT instance_id, execution_id FROM instances WHERE completed_at < $1 ORDER BY completed_at, id LIMIT $2",
		before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	pairs := make([]instancePair, 0, limit)
	for rows.Next() {
		var p instancePair
		if err := rows.Scan(&p.instanceID, &p.executionID); err != nil {
			return nil, err
		}
		pairs = append(pairs, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return pairs, nil
}

func (pb *postgresBackend) deleteInstancePairs(ctx context.Context, pairs []instancePair) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	if len(pairs) == 0 {
		return nil
	}

	placeholders := make([]string, len(pairs))
	args := make([]any, 0, len(pairs)*2)
	for i, p := range pairs {
		placeholders[i] = fmt.Sprintf("($%d::text, $%d::text)", i*2+1, i*2+2)
		args = append(args, p.instanceID, p.executionID)
	}

	// Delete every table keyed on (instance_id, execution_id) in a single
	// statement so there are no orphaned rows (pending events, activities) and
	// only one round-trip. Table names are a fixed list.
	query := `WITH pairs(instance_id, execution_id) AS (VALUES ` + strings.Join(placeholders, ", ") + `),
		d_history AS (
			DELETE FROM history h USING pairs p
			WHERE h.instance_id = p.instance_id AND h.execution_id = p.execution_id
		),
		d_attributes AS (
			DELETE FROM attributes a USING pairs p
			WHERE a.instance_id = p.instance_id AND a.execution_id = p.execution_id
		),
		d_pending_events AS (
			DELETE FROM pending_events e USING pairs p
			WHERE e.instance_id = p.instance_id AND e.execution_id = p.execution_id
		),
		d_activities AS (
			DELETE FROM activities a USING pairs p
			WHERE a.instance_id = p.instance_id AND a.execution_id = p.execution_id
		)
		DELETE FROM instances i USING pairs p
		WHERE i.instance_id = p.instance_id AND i.execution_id = p.execution_id`

	if _, err := pb.db.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("deleting instances: %w", err)
	}

	return nil
}

func (pb *postgresBackend) CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := insertEventForInstance(ctx, tx, instance.InstanceID, instance.ExecutionID, event); err != nil {
		return err
	}

	return tx.Commit()
}

// resolveActiveExecution resolves the target execution for instanceID and locks
// the instance row for update. When executionID is empty, the instance's active
// execution is used; otherwise the given execution must exist and be active.
func resolveActiveExecution(ctx context.Context, tx *sql.Tx, instanceID, executionID string) (*core.WorkflowInstance, error) {
	var (
		query string
		args  []any
	)
	if executionID != "" {
		query = "SELECT execution_id FROM instances WHERE instance_id = $1 AND execution_id = $2 AND state = $3 LIMIT 1 FOR UPDATE"
		args = []any{instanceID, executionID, core.WorkflowInstanceStateActive}
	} else {
		query = "SELECT execution_id FROM instances WHERE instance_id = $1 AND state = $2 LIMIT 1 FOR UPDATE"
		args = []any{instanceID, core.WorkflowInstanceStateActive}
	}

	var resolvedExecutionID string
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&resolvedExecutionID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, engine.ErrInstanceNotFound
		}
		return nil, fmt.Errorf("looking up workflow instance: %w", err)
	}

	return core.NewWorkflowInstance(instanceID, resolvedExecutionID), nil
}

// insertEventForInstance resolves the target execution for instanceID and inserts
// event into pending_events. When executionID is empty, the instance's active
// execution is used; otherwise the given execution must exist.
func insertEventForInstance(ctx context.Context, tx *sql.Tx, instanceID, executionID string, event *history.Event) (*core.WorkflowInstance, error) {
	instance, err := resolveActiveExecution(ctx, tx, instanceID, executionID)
	if err != nil {
		return nil, err
	}

	if err := insertPendingEvents(ctx, tx, instance, []*history.Event{event}); err != nil {
		return nil, err
	}

	return instance, nil
}

func (pb *postgresBackend) GetWorkflowInstanceHistory(ctx context.Context, instance *core.WorkflowInstance, lastSequenceID *int64) ([]*history.Event, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	return pb.getWorkflowInstanceHistory(ctx, instance, lastSequenceID, 0)
}

// GetWorkflowInstanceHistoryPage returns at most limit events after afterSequenceID.
func (pb *postgresBackend) GetWorkflowInstanceHistoryPage(ctx context.Context, instance *core.WorkflowInstance, afterSequenceID *int64, limit int) ([]*history.Event, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	return pb.getWorkflowInstanceHistory(ctx, instance, afterSequenceID, limit)
}

func (pb *postgresBackend) getWorkflowInstanceHistory(ctx context.Context, instance *core.WorkflowInstance, afterSequenceID *int64, limit int) ([]*history.Event, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()

	args := []any{instance.InstanceID, instance.ExecutionID}
	query := "SELECT h.event_id, h.sequence_id, h.event_type, h.timestamp, h.schedule_event_id, a.data, h.visible_at FROM history h JOIN attributes a ON h.event_id = a.event_id AND a.instance_id = h.instance_id AND a.execution_id = h.execution_id WHERE h.instance_id = $1 AND h.execution_id = $2"
	if afterSequenceID != nil {
		args = append(args, *afterSequenceID)
		query += fmt.Sprintf(" AND h.sequence_id > $%d", len(args))
	}
	query += " ORDER BY h.sequence_id"
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}

	historyEvents, err := pb.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("getting history: %w", err)
	}

	defer historyEvents.Close()

	h := make([]*history.Event, 0)

	for historyEvents.Next() {
		var attributes []byte

		historyEvent := &history.Event{}

		if err := historyEvents.Scan(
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

		h = append(h, historyEvent)
	}

	if historyEvents.Err() != nil {
		return nil, historyEvents.Err()
	}

	// Inject promoted input/result onto the start/finished events AFTER the result set
	// is fully consumed. The helpers are single-row lookups; no transaction is needed.
	for _, ev := range h {
		if err := injectPromotedInput(ctx, pb.db, instance.InstanceID, instance.ExecutionID, ev); err != nil {
			return nil, err
		}
		if err := injectPromotedResult(ctx, pb.db, instance.InstanceID, instance.ExecutionID, ev); err != nil {
			return nil, err
		}
	}

	return h, nil
}

func (pb *postgresBackend) GetWorkflowInstanceState(ctx context.Context, instance *core.WorkflowInstance) (core.WorkflowInstanceState, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	row := pb.db.QueryRowContext(
		ctx,
		"SELECT state FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID,
		instance.ExecutionID,
	)

	var state core.WorkflowInstanceState
	if err := row.Scan(&state); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return core.WorkflowInstanceStateActive, engine.ErrInstanceNotFound
		}
		return core.WorkflowInstanceStateActive, fmt.Errorf("scanning instance state: %w", err)
	}

	return state, nil
}

// createInstance inserts a new execution. It returns false with
// engine.ErrInstanceAlreadyExists when another active execution for the instance
// already exists (or the same execution ID is taken), instead of surfacing a
// unique violation: ON CONFLICT DO NOTHING keeps the surrounding transaction
// usable for signal-with-start's signal path.
func createInstance(ctx context.Context, tx *sql.Tx, queue core.Queue, wfi *core.WorkflowInstance, metadata *core.WorkflowMetadata, name string, input []byte, previousExecutionID string) (bool, error) {
	var parentInstanceID, parentExecutionID *string
	var parentEventID *int64
	if wfi.SubWorkflow() {
		parentInstanceID = &wfi.Parent.InstanceID
		parentExecutionID = &wfi.Parent.ExecutionID
		parentEventID = &wfi.ParentEventID
	}

	metadataJson, err := json.Marshal(metadata)
	if err != nil {
		return false, fmt.Errorf("marshaling metadata: %w", err)
	}

	var prevExecID *string
	if previousExecutionID != "" {
		prevExecID = &previousExecutionID
	}

	res, err := tx.ExecContext(
		ctx,
		"INSERT INTO instances (queue, instance_id, execution_id, parent_instance_id, parent_execution_id, parent_schedule_event_id, metadata, state, workflow_name, input, previous_execution_id) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11) ON CONFLICT DO NOTHING",
		string(queue),
		wfi.InstanceID,
		wfi.ExecutionID,
		parentInstanceID,
		parentExecutionID,
		parentEventID,
		string(metadataJson),
		core.WorkflowInstanceStateActive,
		name,
		input,
		prevExecID,
	)
	if err != nil {
		return false, fmt.Errorf("inserting workflow instance: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("checking inserted workflow instance: %w", err)
	}
	if rows == 0 {
		// The partial unique index idx_instances_active_instance_id guarantees at
		// most one active execution per instance; a conflict can also be the same
		// (instance_id, execution_id) pair.
		return false, engine.ErrInstanceAlreadyExists
	}

	return true, nil
}

// isUniqueViolation reports whether err is a Postgres unique-constraint violation (SQLSTATE 23505).
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}

// queryRower is satisfied by *sql.DB and *sql.Tx. Promoted-column reads are
// single-row lookups that do not need a transaction, so the helpers accept
// either.
type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// loadPromotedInput reads the promoted instances.input column (JSON-encoded
// []payload.Payload) for an instance. Phase 2 step 1: the workflow Inputs on a
// WorkflowExecutionStarted event are sourced from this column instead of the event
// blob, proving the column as the replay source while the blob still carries them.
func loadPromotedInput(ctx context.Context, q queryRower, instanceID, executionID string) ([]payload.Payload, bool, error) {
	var raw []byte
	err := q.QueryRowContext(ctx,
		"SELECT input FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instanceID, executionID,
	).Scan(&raw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(raw) == 0 {
		return nil, false, nil
	}
	if err := history.CheckAttributeSize(raw); err != nil {
		return nil, false, fmt.Errorf("promoted input: %w", err)
	}
	var inputs []payload.Payload
	if err := json.Unmarshal(raw, &inputs); err != nil {
		return nil, false, fmt.Errorf("unmarshaling promoted input: %w", err)
	}
	return inputs, true, nil
}

// injectPromotedInput overwrites a WorkflowExecutionStarted event's Inputs with the
// promoted instances.input column value, if present. No-op for other event types.
func injectPromotedInput(ctx context.Context, q queryRower, instanceID, executionID string, event *history.Event) error {
	if event.Type != history.EventType_WorkflowExecutionStarted {
		return nil
	}
	inputs, found, err := loadPromotedInput(ctx, q, instanceID, executionID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	return applyPromotedInput(event, inputs)
}

// applyPromotedInput overwrites a WorkflowExecutionStarted event's Inputs with
// the promoted instances.input value. A nil inputs slice (column absent or
// empty) leaves the event untouched. It is shared by the single-event
// injection paths (injectPromotedInput) and the batch-claim prefetch
// (promotedColumns.inject), so the overwrite logic exists in exactly one place.
func applyPromotedInput(event *history.Event, inputs []payload.Payload) error {
	if inputs == nil || event.Type != history.EventType_WorkflowExecutionStarted {
		return nil
	}
	a, ok := event.Attributes.(*history.ExecutionStartedAttributes)
	if !ok {
		return nil
	}
	a.Inputs = inputs
	return nil
}

// loadPromotedResult reads the promoted instances.result and instances.error columns
// for an instance. result is the raw final result payload bytes; errorJSON is the
// JSON-encoded *workflowerrors.Error (or empty). Phase 2 (result): the terminal
// WorkflowExecutionFinished event's Result/Error are sourced from these columns.
func loadPromotedResult(ctx context.Context, q queryRower, instanceID, executionID string) (result []byte, errorJSON []byte, found bool, err error) {
	var resRaw, errRaw []byte
	err = q.QueryRowContext(ctx,
		"SELECT result, error FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instanceID, executionID,
	).Scan(&resRaw, &errRaw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	return resRaw, errRaw, true, nil
}

// promotedColumns holds the promoted input/result/error values for one claimed
// instance, prefetched for a batch of claim candidates by loadPromotedColumns.
type promotedColumns struct {
	input   []payload.Payload // instances.input, unmarshaled; nil when absent/empty
	result  []byte            // instances.result; nil when absent
	errJSON []byte            // instances.error; nil when absent
}

// loadPromotedColumns reads the promoted input/result/error columns for the
// given (instance_id, execution_id) pairs in a SINGLE query. Batch claims use
// it instead of the per-event injectPromoted* SELECTs, which issued up to two
// round-trips per task inside the open claim transaction. Instances that need
// no promoted values are simply not passed in, so the common mid-workflow case
// issues no query at all.
func loadPromotedColumns(ctx context.Context, tx *sql.Tx, keys [][2]string) (map[string]*promotedColumns, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	placeholders := make([]string, len(keys))
	args := make([]any, 0, len(keys)*2)
	for i, k := range keys {
		s := 1 + i*2
		placeholders[i] = fmt.Sprintf("($%d, $%d)", s, s+1)
		args = append(args, k[0], k[1])
	}

	query := fmt.Sprintf(`SELECT instance_id, execution_id, input, result, error
		FROM instances WHERE (instance_id, execution_id) IN (%s)`,
		strings.Join(placeholders, ", "))

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("fetching promoted columns: %w", err)
	}
	defer rows.Close()

	out := make(map[string]*promotedColumns, len(keys))
	for rows.Next() {
		var instanceID, executionID string
		var rawInput []byte
		pc := &promotedColumns{}
		if err := rows.Scan(&instanceID, &executionID, &rawInput, &pc.result, &pc.errJSON); err != nil {
			return nil, fmt.Errorf("scanning promoted columns: %w", err)
		}
		if len(rawInput) > 0 {
			if err := history.CheckAttributeSize(rawInput); err != nil {
				return nil, fmt.Errorf("promoted input: %w", err)
			}
			if err := json.Unmarshal(rawInput, &pc.input); err != nil {
				return nil, fmt.Errorf("unmarshaling promoted input: %w", err)
			}
		}
		out[instanceKey(instanceID, executionID)] = pc
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// inject applies the prefetched promoted columns to one event of this
// instance. A nil receiver (instance was not prefetched) is a no-op, so the
// batch-claim loop can call it unconditionally.
func (pc *promotedColumns) inject(event *history.Event) error {
	if pc == nil {
		return nil
	}
	if err := applyPromotedInput(event, pc.input); err != nil {
		return err
	}
	return applyPromotedResult(event, pc.result, pc.errJSON)
}

// injectPromotedResult overwrites a WorkflowExecutionFinished event's Result/Error from
// the promoted instances.result/error columns. No-op for other event types. The
// executor ignores this event on replay, so this only affects reader paths
// (GetWorkflowResult, diag). SubWorkflowCompleted/Failed are intentionally NOT touched —
// those are parent-delivery messages, not duplicates of this terminal event.
func injectPromotedResult(ctx context.Context, q queryRower, instanceID, executionID string, event *history.Event) error {
	if event.Type != history.EventType_WorkflowExecutionFinished {
		return nil
	}
	result, errorJSON, found, err := loadPromotedResult(ctx, q, instanceID, executionID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	return applyPromotedResult(event, result, errorJSON)
}

// applyPromotedResult overwrites a WorkflowExecutionFinished event's Result and
// Error from the promoted instances.result/error columns; empty values leave the
// event untouched. It is shared by the single-event injection paths
// (injectPromotedResult) and the batch-claim prefetch (promotedColumns.inject),
// so the overwrite logic exists in exactly one place.
func applyPromotedResult(event *history.Event, result, errorJSON []byte) error {
	if event.Type != history.EventType_WorkflowExecutionFinished {
		return nil
	}
	a, ok := event.Attributes.(*history.ExecutionCompletedAttributes)
	if !ok {
		return nil
	}
	if len(result) > 0 {
		a.Result = result
	}
	if len(errorJSON) > 0 {
		if err := history.CheckAttributeSize(errorJSON); err != nil {
			return fmt.Errorf("promoted error: %w", err)
		}
		var werr workflowerrors.Error
		if err := json.Unmarshal(errorJSON, &werr); err != nil {
			return fmt.Errorf("unmarshaling promoted error: %w", err)
		}
		a.Error = &werr
	}
	return nil
}

// stripStartInputs returns a shallow copy of a WorkflowExecutionStarted event whose
// ExecutionStartedAttributes.Inputs is nil, so the serialized attribute blob does NOT
// duplicate the inputs now stored in the instances.input column (Phase 2 step 2). The
// caller's event is left untouched — only the copy used for the blob insert is stripped.
// Non-start events are returned unchanged.
func stripStartInputs(event *history.Event) *history.Event {
	if event.Type != history.EventType_WorkflowExecutionStarted {
		return event
	}
	a, ok := event.Attributes.(*history.ExecutionStartedAttributes)
	if !ok || len(a.Inputs) == 0 {
		return event
	}
	attrCopy := *a
	attrCopy.Inputs = nil

	evCopy := *event
	evCopy.Attributes = &attrCopy
	return &evCopy
}

// stripFinishedResult returns a shallow copy of a WorkflowExecutionFinished event whose
// ExecutionCompletedAttributes.Result/Error are cleared, so the serialized attribute
// blob does NOT duplicate the result/error now stored in the instances.result/error
// columns (Phase 2, result). The caller's event is left untouched. Non-finished events
// (and SubWorkflowCompleted/Failed, which are separate parent-delivery messages) are
// returned unchanged.
func stripFinishedResult(event *history.Event) *history.Event {
	if event.Type != history.EventType_WorkflowExecutionFinished {
		return event
	}
	a, ok := event.Attributes.(*history.ExecutionCompletedAttributes)
	if !ok || (len(a.Result) == 0 && a.Error == nil) {
		return event
	}
	attrCopy := *a
	attrCopy.Result = nil
	attrCopy.Error = nil

	evCopy := *event
	evCopy.Attributes = &attrCopy
	return &evCopy
}

// SignalWorkflow signals a running workflow instance
func (pb *postgresBackend) SignalWorkflow(ctx context.Context, instanceID string, event *history.Event) error {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()
	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Locking the instance row here serializes concurrent signals, so the pending
	// cap below cannot be raced past.
	instance, err := resolveActiveExecution(ctx, tx, instanceID, "")
	if err != nil {
		if errors.Is(err, engine.ErrInstanceNotFound) {
			return engine.ErrInstanceNotFound
		}
		return fmt.Errorf("resolving signal target: %w", err)
	}

	if err := pb.enforcePendingSignalCap(ctx, tx, instance); err != nil {
		return err
	}

	if err := insertPendingEvents(ctx, tx, instance, []*history.Event{event}); err != nil {
		return fmt.Errorf("inserting signal event: %w", err)
	}

	return tx.Commit()
}

// enforcePendingSignalCap rejects a new signal when the execution's unprocessed
// signals already reach Options.MaxPendingSignalsPerInstance or
// MaxPendingSignalBytes. The caller holds the instance row lock.
func (pb *postgresBackend) enforcePendingSignalCap(ctx context.Context, tx *sql.Tx, instance *core.WorkflowInstance) error {
	maxCount := pb.options.MaxPendingSignalsPerInstance
	maxBytes := pb.options.MaxPendingSignalBytes
	if maxCount <= 0 && maxBytes <= 0 {
		return nil
	}

	var count, bytes int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(SUM(OCTET_LENGTH(a.data)), 0)
		FROM pending_events pe
		LEFT JOIN attributes a
		  ON a.instance_id = pe.instance_id
		 AND a.execution_id = pe.execution_id
		 AND a.event_id = pe.event_id
		WHERE pe.instance_id = $1 AND pe.execution_id = $2 AND pe.event_type = $3`,
		instance.InstanceID, instance.ExecutionID, history.EventType_SignalReceived,
	).Scan(&count, &bytes); err != nil {
		return fmt.Errorf("counting pending signals: %w", err)
	}

	if maxCount > 0 && count >= maxCount {
		return fmt.Errorf("%w: instance %q has %d pending signals (limit %d)",
			engine.ErrTooManyPendingSignals, instance.InstanceID, count, maxCount)
	}

	if maxBytes > 0 && bytes >= maxBytes {
		return fmt.Errorf("%w: instance %q has %d pending signal bytes (limit %d)",
			engine.ErrTooManyPendingSignals, instance.InstanceID, bytes, maxBytes)
	}

	return nil
}
