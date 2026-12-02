package workerengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_RetentionWorker_CleanupOnce(t *testing.T) {
	mb := &backend.MockBackend{}
	mb.On("RemoveWorkflowInstances", mock.Anything, mock.MatchedBy(func(opt backend.RemovalOption) bool {
		ro := backend.DefaultRemovalOptions
		opt(&ro)
		// The cutoff should be roughly one period ago.
		return time.Since(ro.FinishedBefore) >= 50*time.Minute
	})).Return(nil)

	r := &RetentionWorker{
		backend:  mb,
		logger:   slog.Default(),
		period:   time.Hour,
		interval: time.Hour,
		done:     make(chan struct{}),
	}

	r.cleanupOnce(context.Background())

	mb.AssertExpectations(t)
}

func Test_RetentionWorker_Disabled(t *testing.T) {
	mb := &backend.MockBackend{}
	mb.On("Options").Return(backend.ApplyOptions(backend.WithRetentionPeriod(0)))

	w := NewRetentionWorker(mb)
	require.NoError(t, w.Start(context.Background()))
	require.NoError(t, w.WaitForCompletion())

	mb.AssertNotCalled(t, "RemoveWorkflowInstances", mock.Anything)
}
