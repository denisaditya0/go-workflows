package workerengine

import (
	"context"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

// rateLimitClaimBackend satisfies engine.Backend through the generated mock and
// adds the optional claim path, recording what the worker actually asked for.
type rateLimitClaimBackend struct {
	*mockbackend.MockBackend

	nextDue time.Time

	calls  int
	queues [][]core.Queue
	limits []int
}

func (b *rateLimitClaimBackend) ClaimActivityTasks(
	_ context.Context,
	queues []core.Queue,
	limit int,
) (engine.TaskClaim[engine.ActivityTask], error) {
	b.calls++
	b.queues = append(b.queues, append([]core.Queue(nil), queues...))
	b.limits = append(b.limits, limit)

	claim := engine.TaskClaim[engine.ActivityTask]{NextDue: b.nextDue}
	if len(queues) > 0 {
		claim.Tasks = []*engine.ActivityTask{{ID: "task", Queue: queues[0]}}
	}

	return claim, nil
}

func newRateLimitedActivityWorker(b *rateLimitClaimBackend, limits map[core.Queue]RateLimit) *ActivityTaskWorker {
	return &ActivityTaskWorker{
		backend:     b,
		rateLimiter: newRateLimiter(limits, time.Now()),
	}
}

// TestActivityTaskWorker_ClaimHonorsRateLimit is the regression test for the
// claim refactor that bypassed the token bucket: a throttled queue must not be
// claimed from, and must not even reach the backend.
func TestActivityTaskWorker_ClaimHonorsRateLimit(t *testing.T) {
	t.Parallel()

	due := time.Now().Add(time.Minute)
	b := &rateLimitClaimBackend{nextDue: due}
	w := newRateLimitedActivityWorker(b, map[core.Queue]RateLimit{
		core.QueueDefault: {PerSecond: 0.001, Burst: 1},
	})

	tasks, nextDue, err := w.claim(context.Background(), []core.Queue{core.QueueDefault}, 5)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, due, nextDue, "the claim hint must still reach the poller")
	require.Equal(t, 1, b.calls)

	tasks, nextDue, err = w.claim(context.Background(), []core.Queue{core.QueueDefault}, 5)
	require.NoError(t, err)
	require.Empty(t, tasks, "the queue has no tokens left")
	require.True(t, nextDue.IsZero())
	require.Equal(t, 1, b.calls, "a throttled queue must not reach the backend")
}

// TestActivityTaskWorker_ClaimClampsBatchToTokens ensures the claim never asks
// for more tasks than the buckets can start.
func TestActivityTaskWorker_ClaimClampsBatchToTokens(t *testing.T) {
	t.Parallel()

	b := &rateLimitClaimBackend{}
	w := newRateLimitedActivityWorker(b, map[core.Queue]RateLimit{
		core.QueueDefault: {PerSecond: 0.001, Burst: 2},
	})

	_, _, err := w.claim(context.Background(), []core.Queue{core.QueueDefault}, 5)
	require.NoError(t, err)
	require.Equal(t, []int{2}, b.limits)
}

// TestActivityTaskWorker_ClaimServesUnlimitedQueueWhileAnotherIsThrottled
// covers the mixed case: an exhausted limited queue must not hide work on an
// unlimited one.
func TestActivityTaskWorker_ClaimServesUnlimitedQueueWhileAnotherIsThrottled(t *testing.T) {
	t.Parallel()

	const (
		limitedQueue   core.Queue = "limited-queue"
		unlimitedQueue core.Queue = "unlimited-queue"
	)

	b := &rateLimitClaimBackend{}
	w := newRateLimitedActivityWorker(b, map[core.Queue]RateLimit{
		limitedQueue: {PerSecond: 0.001, Burst: 1},
	})
	queues := []core.Queue{limitedQueue, unlimitedQueue}

	_, _, err := w.claim(context.Background(), queues, 5)
	require.NoError(t, err)
	require.Equal(t, queues, b.queues[0])

	_, _, err = w.claim(context.Background(), queues, 5)
	require.NoError(t, err)
	require.Equal(t, []core.Queue{unlimitedQueue}, b.queues[1])
}

// TestActivityTaskWorker_ClaimWithoutLimitsPassesThrough guards the common case:
// with no queue limited, the claim reaches the backend unchanged.
func TestActivityTaskWorker_ClaimWithoutLimitsPassesThrough(t *testing.T) {
	t.Parallel()

	b := &rateLimitClaimBackend{}
	w := newRateLimitedActivityWorker(b, nil)
	queues := []core.Queue{core.QueueDefault, "other-queue"}

	_, _, err := w.claim(context.Background(), queues, 7)
	require.NoError(t, err)
	require.Equal(t, queues, b.queues[0])
	require.Equal(t, []int{7}, b.limits)
}

// TestActivityTaskWorker_ClaimReportsTokenWait checks that the poller can learn
// when a throttled queue refills; nextTokenWait feeds the idle decision.
func TestActivityTaskWorker_ClaimReportsTokenWait(t *testing.T) {
	t.Parallel()

	b := &rateLimitClaimBackend{}
	w := newRateLimitedActivityWorker(b, map[core.Queue]RateLimit{
		core.QueueDefault: {PerSecond: 1, Burst: 1},
	})

	_, _, err := w.claim(context.Background(), []core.Queue{core.QueueDefault}, 1)
	require.NoError(t, err)

	wait := w.nextTokenWait([]core.Queue{core.QueueDefault}, time.Now())
	require.Positive(t, wait, "an exhausted bucket must report when it refills")
	require.LessOrEqual(t, wait, time.Second)
}
