package workerengine

import (
	"context"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/stretchr/testify/require"
)

// retentionBackend records the retention sweep call.
type retentionBackend struct {
	*mockbackend.MockBackend

	removed chan struct{}
}

func (b *retentionBackend) RemoveWorkflowInstances(context.Context, ...engine.RemovalOption) error {
	select {
	case b.removed <- struct{}{}:
	default:
	}

	return nil
}

// TestRetentionWorkerCleans verifies the retained cleanup mechanism: when a
// retention period is configured, the worker periodically removes finished
// instances (the expiration system workflow was removed in favour of this).
func TestRetentionWorkerCleans(t *testing.T) {
	b := &retentionBackend{removed: make(chan struct{}, 1)}
	b.MockBackend = &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(
		engine.WithRetentionPeriod(time.Hour),
		engine.WithRetentionCleanInterval(10*time.Millisecond),
	))

	worker := NewRetentionWorker(b)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.NoError(t, worker.Start(ctx))

	select {
	case <-b.removed:
	case <-time.After(3 * time.Second):
		t.Fatal("retention worker did not run a cleanup sweep")
	}

	cancel()
	require.NoError(t, worker.WaitForCompletion())
}

// TestRetentionWorkerDisabled checks a zero period makes the worker a no-op that
// completes immediately.
func TestRetentionWorkerDisabled(t *testing.T) {
	b := &retentionBackend{removed: make(chan struct{}, 1)}
	b.MockBackend = &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions())

	worker := NewRetentionWorker(b)
	require.NoError(t, worker.Start(context.Background()))
	require.NoError(t, worker.WaitForCompletion())

	select {
	case <-b.removed:
		t.Fatal("retention worker must not sweep when the period is zero")
	default:
	}
}
