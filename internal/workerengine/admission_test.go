package workerengine

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueueGate_PauseResume(t *testing.T) {
	gate := NewQueueGate()
	queues := []core.Queue{"q1", "q2"}

	require.False(t, gate.IsPaused("q1"))
	require.Equal(t, queues, gate.filter(queues))

	gate.Pause("q1")
	require.True(t, gate.IsPaused("q1"))
	require.Equal(t, []core.Queue{"q2"}, gate.filter(queues))

	// Pausing again is a no-op.
	gate.Pause("q1")
	require.Equal(t, []core.Queue{"q2"}, gate.filter(queues))

	gate.Pause("q2")
	require.Empty(t, gate.filter(queues))

	gate.Resume("q1")
	require.False(t, gate.IsPaused("q1"))
	require.Equal(t, []core.Queue{"q1"}, gate.filter(queues))

	// Resuming a queue that is not paused is a no-op.
	gate.Resume("q1")
	require.Equal(t, []core.Queue{"q1"}, gate.filter(queues))

	gate.Resume("q2")
	require.Equal(t, queues, gate.filter(queues))
}

func TestWorker_PollSkipsPausedQueues(t *testing.T) {
	b := createMockBackend()
	gate := NewQueueGate()

	gate.Pause("q1")

	tw := &mockTaskWorker{}
	tw.On("Get", mock.Anything, []core.Queue{"q2", core.QueueSystem}).Return(nil, nil).Once()

	w := NewWorker(b, tw, &WorkerOptions{
		Pollers:         1,
		Queues:          []core.Queue{"q1", "q2"},
		PollingInterval: time.Second,
		QueueGate:       gate,
	})

	task, err := w.poll(context.Background(), time.Second)
	require.NoError(t, err)
	require.Nil(t, task)
	tw.AssertExpectations(t)

	// Pausing every configured queue means no claim is issued at all.
	gate.Pause("q2")
	gate.Pause(core.QueueSystem)
	task, err = w.poll(context.Background(), time.Second)
	require.NoError(t, err)
	require.Nil(t, task)
	tw.AssertNumberOfCalls(t, "Get", 1)
}

func TestWorker_GetBatchSkipsPausedQueues(t *testing.T) {
	b := createMockBackend()
	gate := NewQueueGate()
	gate.Pause("q1")

	tw := &mockTaskWorker{}
	tw.On("GetBatch", mock.Anything, []core.Queue{"q2", core.QueueSystem}, 5).Return(nil, nil).Once()

	w := NewWorker(b, tw, &WorkerOptions{
		Pollers:         1,
		Queues:          []core.Queue{"q1", "q2"},
		PollingInterval: time.Second,
		QueueGate:       gate,
	})

	tasks, err := w.pollBatch(context.Background(), 5)
	require.NoError(t, err)
	require.Nil(t, tasks)
	tw.AssertExpectations(t)
}

func TestActivityTaskWorker_SetRateLimitAtRuntime(t *testing.T) {
	atw := &ActivityTaskWorker{rateLimiter: newRateLimiter(nil, time.Now())}

	_, ok := atw.GetRateLimit("q")
	require.False(t, ok)

	atw.SetRateLimit("q", RateLimit{PerSecond: 2, Burst: 3})
	got, ok := atw.GetRateLimit("q")
	require.True(t, ok)
	require.Equal(t, RateLimit{PerSecond: 2, Burst: 3}, got)

	atw.SetRateLimit("q", RateLimit{})
	_, ok = atw.GetRateLimit("q")
	require.False(t, ok)
}
