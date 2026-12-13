package workerengine

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestRateLimiter_NilWhenDisabled(t *testing.T) {
	now := time.Now()

	require.Nil(t, newRateLimiter(nil, now))
	require.Nil(t, newRateLimiter(map[core.Queue]RateLimit{
		"q": {PerSecond: 0, Burst: 5},
	}, now))
}

func TestRateLimiter_AllowAndConsume(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"limited": {PerSecond: 1, Burst: 2},
	}, now)

	queues := []core.Queue{"limited", "free"}

	// Both queues allowed initially (limited has 2 tokens, free is unlimited).
	require.ElementsMatch(t, []core.Queue{"limited", "free"}, rl.allow(queues, now))

	rl.consume("limited", now)
	rl.consume("limited", now)

	// Burst exhausted: only the unlimited queue remains.
	require.Equal(t, []core.Queue{"free"}, rl.allow(queues, now))

	// A second passes: exactly one token refills at 1/s.
	require.Equal(t, []core.Queue{"limited", "free"}, rl.allow(queues, now.Add(time.Second)))

	// Take that token, then confirm a partial refill is not enough for another.
	rl.consume("limited", now.Add(time.Second))

	require.Equal(t, []core.Queue{"free"}, rl.allow(queues, now.Add(time.Second+250*time.Millisecond)))

	// A full second after the last take yields a token again.
	require.Equal(t, []core.Queue{"limited", "free"}, rl.allow(queues, now.Add(2*time.Second)))
}

func TestRateLimiter_RefillCappedAtBurst(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"limited": {PerSecond: 10, Burst: 2},
	}, now)

	// A long idle period must not accumulate more than Burst tokens.
	require.Equal(t, 2, rl.capacity([]core.Queue{"limited"}, now.Add(time.Hour)))
}

func TestRateLimiter_Capacity(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"a": {PerSecond: 1, Burst: 3},
		"b": {PerSecond: 1, Burst: 2},
	}, now)

	require.Equal(t, 5, rl.capacity([]core.Queue{"a", "b"}, now))

	// An unlimited queue makes the cap indeterminate.
	require.Equal(t, -1, rl.capacity([]core.Queue{"a", "free"}, now))
}

func TestActivityTaskWorker_Get_SkipsThrottledQueues(t *testing.T) {
	// MockBackend panics on an unexpected call, so returning without error proves
	// the throttled queue was never polled.
	mb := &backend.MockBackend{}

	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"limited": {PerSecond: 0.001, Burst: 1},
	}, now)
	rl.consume("limited", now) // exhaust the single burst token

	atw := &ActivityTaskWorker{backend: mb, rateLimiter: rl}

	task, err := atw.Get(context.Background(), []core.Queue{"limited"})
	require.NoError(t, err)
	require.Nil(t, task)

	mb.AssertNotCalled(t, "GetActivityTask", mock.Anything, mock.Anything)
}

func TestActivityTaskWorker_Get_UnlimitedQueuePassesThrough(t *testing.T) {
	mb := &backend.MockBackend{}
	mb.On("GetActivityTask", mock.Anything, []core.Queue{"free"}).Return(nil, nil).Once()

	rl := newRateLimiter(map[core.Queue]RateLimit{
		"limited": {PerSecond: 1, Burst: 1},
	}, time.Now())

	atw := &ActivityTaskWorker{backend: mb, rateLimiter: rl}

	task, err := atw.Get(context.Background(), []core.Queue{"free"})
	require.NoError(t, err)
	require.Nil(t, task)

	mb.AssertExpectations(t)
}
