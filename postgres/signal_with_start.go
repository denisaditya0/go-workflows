package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

var _ engine.WorkflowSignalWithStarter = (*postgresBackend)(nil)

// signalWithStartAttempts bounds retries when the active execution disappears
// between the insert attempt and the signal insert (it finished concurrently).
const signalWithStartAttempts = 3

// SignalWithStart starts a new execution with the signal appended, or signals
// the active execution when one already exists, in one transaction.
func (pb *postgresBackend) SignalWithStart(
	ctx context.Context,
	instance *core.WorkflowInstance,
	startEvent, signalEvent *history.Event,
) (*core.WorkflowInstance, bool, error) {
	for attempt := 0; attempt < signalWithStartAttempts; attempt++ {
		target, created, err := pb.signalWithStartOnce(ctx, instance, startEvent, signalEvent)
		if err == nil {
			return target, created, nil
		}

		if !errors.Is(err, engine.ErrInstanceNotFound) {
			return nil, false, err
		}
	}

	return nil, false, engine.ErrInstanceNotFound
}

func (pb *postgresBackend) signalWithStartOnce(
	ctx context.Context,
	instance *core.WorkflowInstance,
	startEvent, signalEvent *history.Event,
) (*core.WorkflowInstance, bool, error) {
	ctx, cancel := pb.qctx(ctx)
	defer cancel()

	tx, err := pb.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelReadCommitted,
	})
	if err != nil {
		return nil, false, fmt.Errorf("starting transaction: %w", err)
	}
	defer tx.Rollback()

	a, ok := startEvent.Attributes.(*history.ExecutionStartedAttributes)
	if !ok {
		return nil, false, fmt.Errorf("signal-with-start: unexpected start event attributes %T", startEvent.Attributes)
	}

	inputJson, err := json.Marshal(a.Inputs)
	if err != nil {
		return nil, false, fmt.Errorf("marshaling input: %w", err)
	}

	created, err := createInstance(ctx, tx, a.Queue, instance, a.Metadata, a.Name, inputJson, "")
	if err != nil && !errors.Is(err, engine.ErrInstanceAlreadyExists) {
		return nil, false, err
	}

	if created {
		if err := insertPendingEvents(ctx, tx, instance, []*history.Event{stripStartInputs(startEvent), signalEvent}); err != nil {
			return nil, false, fmt.Errorf("inserting start and signal events: %w", err)
		}

		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("starting workflow instance with signal: %w", err)
		}

		return instance, true, nil
	}

	// An active execution already exists: deliver the signal to it. The row lock
	// serializes concurrent signals and keeps the pending cap race-free.
	target, err := resolveActiveExecution(ctx, tx, instance.InstanceID, "")
	if err != nil {
		return nil, false, err
	}

	if err := pb.enforcePendingSignalCap(ctx, tx, target); err != nil {
		return nil, false, err
	}

	if err := insertPendingEvents(ctx, tx, target, []*history.Event{signalEvent}); err != nil {
		return nil, false, fmt.Errorf("inserting signal event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("signaling active workflow instance: %w", err)
	}

	return target, false, nil
}
