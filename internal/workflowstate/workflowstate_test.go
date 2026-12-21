package workflowstate

import (
	"log/slog"
	"testing"
	"time"

	"uuid"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/stretchr/testify/require"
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

func Test_CommandPruningKeepsOrderAndBoundsState(t *testing.T) {
	i := core.NewWorkflowInstance(uuid.New().String(), "")

	wfState := NewWorkflowState(i, slog.Default(), clock.New())

	// Commands are executed in creation order; pruning must preserve it for the
	// survivors while removing resolved ones entirely.
	first := wfState.GetNextScheduleEventID()
	wfState.AddCommand(command.NewScheduleTimerCommand(first, time.Now(), "first"))
	second := wfState.GetNextScheduleEventID()
	wfState.AddCommand(command.NewScheduleTimerCommand(second, time.Now(), "second"))

	wfState.RemoveCommand(first)
	require.Nil(t, wfState.CommandByScheduleEventID(first))

	live := wfState.Commands()
	require.Len(t, live, 1)
	require.Equal(t, second, live[0].ID())

	// A long-lived execution must not accumulate resolved commands.
	for n := 0; n < 1000; n++ {
		id := wfState.GetNextScheduleEventID()
		wfState.AddCommand(command.NewScheduleTimerCommand(id, time.Now(), "churn"))
		wfState.RemoveCommand(id)
	}

	require.Len(t, wfState.Commands(), 1)
	require.Len(t, wfState.commandIndex, 1)
}

func Test_MarkAbandonedIsBounded(t *testing.T) {
	i := core.NewWorkflowInstance(uuid.New().String(), "")

	wfState := NewWorkflowState(i, slog.Default(), clock.New())

	total := maxAbandonedCommands + 100
	for n := 1; n <= total; n++ {
		wfState.MarkAbandoned(int64(n))
	}

	require.Len(t, wfState.abandoned, maxAbandonedCommands)
	require.False(t, wfState.IsAbandoned(1), "the oldest tombstone is evicted")
	require.True(t, wfState.IsAbandoned(int64(total)))
	require.Empty(t, wfState.commandIndex)
}
