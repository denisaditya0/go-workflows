package workerengine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestWorker_StuckHandlerReplacementAndCap verifies stuck detection on task
// timeout, capped replacement slots, and the restart-recommended signal once the
// cap is reached.
func TestWorker_StuckHandlerReplacementAndCap(t *testing.T) {
	mb := createMockBackend()

	tw := &mockTaskWorker{}
	tw.On("Start", mock.Anything, mock.Anything).Return(nil)
	tw.On("Get", mock.Anything, mock.Anything).Return(&testTask{ID: 1, Data: "t"}, nil)

	var started atomic.Int32
	release := make(chan struct{})
	tw.On("Execute", mock.Anything, mock.Anything).Run(func(mock.Arguments) {
		started.Add(1)
		<-release
	}).Return(nil, context.Canceled)

	infos := make(chan StuckTask, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := NewWorker(mb, tw, &WorkerOptions{
		Pollers:              1,
		MaxParallelTasks:     1,
		PollingInterval:      5 * time.Millisecond,
		TaskTimeout:          30 * time.Millisecond,
		TaskStuckHandler:     func(info StuckTask) { infos <- info },
		MaxStuckReplacements: 1,
		Queues:               []core.Queue{core.QueueDefault},
	})
	require.NoError(t, w.Start(ctx))

	next := func() StuckTask {
		select {
		case info := <-infos:
			return info
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for stuck task info")
			return StuckTask{}
		}
	}

	first := next()
	require.Equal(t, "timeout", first.Reason)
	require.True(t, first.ReplacementGranted)
	require.False(t, first.MaxReplacementsReached)

	// The freed slot admits one replacement task; once the cap is reached no
	// further slots are freed and the info tells the handler a restart is due.
	second := next()
	require.Equal(t, "timeout", second.Reason)
	require.False(t, second.ReplacementGranted)
	require.True(t, second.MaxReplacementsReached)

	require.Eventually(t, func() bool { return started.Load() == 2 }, time.Second, 5*time.Millisecond)
	require.Equal(t, int32(2), started.Load(), "no third task may start while the replacement cap is reached")

	close(release)
	cancel()
	require.NoError(t, w.WaitForCompletion())
}
