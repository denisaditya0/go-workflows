package workerengine

import (
	"context"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/core"
)

// RateLimit caps how many activity tasks a single worker starts per second for
// one queue.
type RateLimit struct {
	// PerSecond is the sustained rate. Declared as float64 so sub-1 rates are
	// expressible (0.5 = one task every two seconds).
	PerSecond float64

	// Burst is the maximum number of tasks that may start back-to-back after an
	// idle period. Values below 1 are treated as 1.
	Burst int
}

// rateLimitWait bounds how long a poll waits before retrying when every
// configured queue is throttled, so the poll loop does not spin.
const rateLimitWait = 50 * time.Millisecond

// rateBucket is a token bucket. Tokens refill at rate per second up to burst.
type rateBucket struct {
	mu     sync.Mutex
	tokens float64
	burst  float64
	rate   float64
	last   time.Time
}

func newRateBucket(rl RateLimit, now time.Time) *rateBucket {
	burst := float64(rl.Burst)
	if burst < 1 {
		burst = 1
	}

	return &rateBucket{
		tokens: burst,
		burst:  burst,
		rate:   rl.PerSecond,
		last:   now,
	}
}

func (b *rateBucket) refill(now time.Time) {
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
	}

	b.last = now
}

func (b *rateBucket) available(now time.Time) int {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.refill(now)

	return int(b.tokens)
}

func (b *rateBucket) take(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.refill(now)
	if b.tokens < 1 {
		return false
	}

	b.tokens--

	return true
}

// rateLimiter holds one bucket per rate-limited queue. Queues without a bucket
// are unlimited.
type rateLimiter struct {
	buckets map[core.Queue]*rateBucket
}

// newRateLimiter returns nil when no queue has a positive rate, so the caller
// can skip gating entirely.
func newRateLimiter(limits map[core.Queue]RateLimit, now time.Time) *rateLimiter {
	buckets := make(map[core.Queue]*rateBucket, len(limits))
	for q, rl := range limits {
		if rl.PerSecond <= 0 {
			continue
		}

		buckets[q] = newRateBucket(rl, now)
	}

	if len(buckets) == 0 {
		return nil
	}

	return &rateLimiter{buckets: buckets}
}

// allow returns the queues that currently have at least one token, so a poll
// only asks the backend for work it is willing to start. Queues without a
// bucket are always allowed.
func (l *rateLimiter) allow(queues []core.Queue, now time.Time) []core.Queue {
	allowed := make([]core.Queue, 0, len(queues))

	for _, q := range queues {
		if b, limited := l.buckets[q]; limited && b.available(now) < 1 {
			continue
		}

		allowed = append(allowed, q)
	}

	return allowed
}

// capacity reports how many tasks may be claimed across the given queues, or -1
// when the limit cannot be determined because an unlimited queue is included.
func (l *rateLimiter) capacity(queues []core.Queue, now time.Time) int {
	total := 0

	for _, q := range queues {
		b, limited := l.buckets[q]
		if !limited {
			return -1
		}

		total += b.available(now)
	}

	return total
}

// consume takes one token for a queue, if it has one. A miss only means another
// poller won the race, which at worst overshoots the configured rate by the
// number of concurrent pollers.
func (l *rateLimiter) consume(q core.Queue, now time.Time) {
	if b, ok := l.buckets[q]; ok {
		b.take(now)
	}
}

// waitForRateLimit sleeps briefly so a fully throttled poll loop does not spin.
func waitForRateLimit(ctx context.Context) error {
	timer := time.NewTimer(rateLimitWait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
