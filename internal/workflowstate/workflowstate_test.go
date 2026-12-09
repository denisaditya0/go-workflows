package workflowstate

import (
	"log/slog"
	"testing"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend/converter"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/sync"
	"github.com/stretchr/testify/require"
	"uuid"
)

func Test_PendingFutures(t *testing.T) {
	i := core.NewWorkflowInstance(uuid.New().String(), "")

	wfState := NewWorkflowState(i, slog.Default(), clock.New())

	require.False(t, wfState.HasPendingFutures())

	f := sync.NewFuture[int]()
	wfState.TrackFuture(1, AsDecodingSettable[int](converter.DefaultConverter, "f", f))

	require.True(t, wfState.HasPendingFutures())

	wfState.RemoveFuture(1)

	require.False(t, wfState.HasPendingFutures())
}
