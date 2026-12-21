package workerengine

import (
	"context"
	"log/slog"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
)

const defaultRetentionCleanInterval = time.Hour

// RetentionWorker periodically deletes terminal workflow instances (and their
// history/attributes) that finished longer ago than the backend's RetentionPeriod.
// It is a no-op when RetentionPeriod is 0.
//
// When the backend implements MaintenanceLocker, only the replica holding the lock
// runs cleanup; otherwise every replica may run one (deletes are idempotent).
type RetentionWorker struct {
	backend  backend.Backend
	logger   *slog.Logger
	period   time.Duration
	interval time.Duration

	done chan struct{}
}

// NewRetentionWorker builds a RetentionWorker from the backend's options.
func NewRetentionWorker(b backend.Backend) *RetentionWorker {
	opts := b.Options()

	interval := opts.RetentionCleanInterval
	if interval <= 0 {
		interval = defaultRetentionCleanInterval
	}

	return &RetentionWorker{
		backend:  b,
		logger:   opts.Logger,
		period:   opts.RetentionPeriod,
		interval: interval,
		done:     make(chan struct{}),
	}
}

func (r *RetentionWorker) Start(ctx context.Context) error {
	if r.period <= 0 {
		close(r.done)
		return nil
	}

	go r.loop(ctx)
	return nil
}

func (r *RetentionWorker) WaitForCompletion() error {
	<-r.done
	return nil
}

func (r *RetentionWorker) loop(ctx context.Context) {
	defer close(r.done)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.cleanupOnce(ctx)
		}
	}
}

// cleanupOnce deletes instances that have been terminal for longer than the
// retention period. Only one replica runs it when MaintenanceLocker is supported.
func (r *RetentionWorker) cleanupOnce(ctx context.Context) {
	if locker, ok := r.backend.(backend.MaintenanceLocker); ok {
		unlock, acquired, err := locker.TryAcquireMaintenanceLock(ctx, "retention")
		if err != nil {
			r.logger.WarnContext(ctx, "retention lock acquisition failed", "error", err)
			return
		}
		if !acquired {
			r.logger.DebugContext(ctx, "retention cleanup skipped (another replica holds the lock)")
			return
		}
		defer unlock()
	}

	cutoff := time.Now().Add(-r.period)
	if err := r.backend.RemoveWorkflowInstances(ctx, backend.RemoveFinishedBefore(cutoff)); err != nil {
		r.logger.ErrorContext(ctx, "retention cleanup failed", "error", err, "finished_before", cutoff)
	}
}
