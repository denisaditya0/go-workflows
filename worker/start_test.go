package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeStartWorker struct {
	err     error
	ctx     context.Context
	started bool
}

func (f *fakeStartWorker) Start(ctx context.Context) error {
	f.ctx = ctx
	if f.err != nil {
		return f.err
	}
	f.started = true

	return nil
}

func (f *fakeStartWorker) WaitForCompletion() error { return nil }

// TestWorker_StartCancelsStartedWorkersOnFailure verifies a partial Start does
// not leave earlier workers (and their pollers/goroutines) running behind an
// error.
func TestWorker_StartCancelsStartedWorkersOnFailure(t *testing.T) {
	first := &fakeStartWorker{}
	second := &fakeStartWorker{}
	failing := &fakeStartWorker{err: errors.New("boom")}

	w := &Worker{
		backend: newControlTestBackend(),
		workers: []worker{first, second, failing},
	}

	err := w.Start(context.Background())
	require.ErrorContains(t, err, "boom")

	require.True(t, first.started)
	require.True(t, second.started)
	require.NotNil(t, failing.ctx, "the failing worker's Start was invoked")

	require.ErrorIs(t, first.ctx.Err(), context.Canceled)
	require.ErrorIs(t, second.ctx.Err(), context.Canceled)
	require.ErrorIs(t, failing.ctx.Err(), context.Canceled)
}
