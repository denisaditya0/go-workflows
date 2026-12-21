package workerengine

import (
	"context"
	"sync"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestRateLimiter_EmptyIsUnlimited(t *testing.T) {
	now := time.Now()

	rl := newRateLimiter(nil, now)
	require.NotNil(t, rl)
	require.Equal(t, []core.Queue{"a"}, rl.allow([]core.Queue{"a"}, now))
	require.Equal(t, -1, rl.capacity([]core.Queue{"a"}, now))

	rl = newRateLimiter(map[core.Queue]RateLimit{
		"q": {PerSecond: 0, Burst: 5},
	}, now)
	require.NotNil(t, rl)
	require.Equal(t, []core.Queue{"q"}, rl.allow([]core.Queue{"q"}, now))
	require.Equal(t, -1, rl.capacity([]core.Queue{"q"}, now))
}

func TestRateLimiter_SetLimitAtRuntime(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(nil, now)
	queues := []core.Queue{"q"}

	// Initially unlimited.
	require.Equal(t, queues, rl.allow(queues, now))
	require.Equal(t, -1, rl.capacity(queues, now))

	// Enable a limit at runtime.
	rl.setLimit("q", RateLimit{PerSecond: 1, Burst: 1}, now)
	got, ok := rl.getLimit("q")
	require.True(t, ok)
	require.Equal(t, RateLimit{PerSecond: 1, Burst: 1}, got)
	require.Equal(t, queues, rl.allow(queues, now))
	rl.consume("q", now)
	require.Empty(t, rl.allow(queues, now))
	require.Equal(t, 0, rl.capacity(queues, now))

	// Changing the limit resets the bucket to a full burst immediately.
	rl.setLimit("q", RateLimit{PerSecond: 100, Burst: 2}, now)
	require.Equal(t, 2, rl.capacity(queues, now))
	require.Equal(t, queues, rl.allow(queues, now))

	// Clearing restores unlimited behavior.
	rl.setLimit("q", RateLimit{}, now)
	_, ok = rl.getLimit("q")
	require.False(t, ok)
	require.Equal(t, -1, rl.capacity(queues, now))
	require.Equal(t, queues, rl.allow(queues, now))
}

func TestRateLimiter_ConcurrentReload(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"q": {PerSecond: 1000, Burst: 10},
	}, now)
	queues := []core.Queue{"q", "free"}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = rl.allow(queues, now)
				_ = rl.capacity(queues, now)
				rl.consume("q", now)
			}
		}()
	}

	for i := 0; i < 200; i++ {
		rl.setLimit("q", RateLimit{PerSecond: float64(i%5 + 1), Burst: i%3 + 1}, now)
		if i%7 == 0 {
			rl.setLimit("q", RateLimit{}, now)
		}
	}
	wg.Wait()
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
	mb := &mockbackend.MockBackend{}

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
	mb := &mockbackend.MockBackend{}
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

// TestRateLimiter_NextTokenWait verifies the wait is the time until the next
// token for throttled queues, and zero when nothing is throttled.
func TestRateLimiter_NextTokenWait(t *testing.T) {
	now := time.Now()
	rl := newRateLimiter(map[core.Queue]RateLimit{
		"limited": {PerSecond: 10, Burst: 1},
	}, now)

	require.Zero(t, rl.nextTokenWait([]core.Queue{"limited"}, now), "a full bucket needs no wait")

	rl.consume("limited", now)

	wait := rl.nextTokenWait([]core.Queue{"limited"}, now)
	require.GreaterOrEqual(t, wait, 50*time.Millisecond)
	require.LessOrEqual(t, wait, 150*time.Millisecond, "10/s refills one token in ~100ms")

	require.Zero(t, rl.nextTokenWait([]core.Queue{"unlimited"}, now), "unlimited queues never wait")
}
