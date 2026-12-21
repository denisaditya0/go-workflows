package workerengine

import (
	"context"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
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
// are unlimited. The bucket map and limits are guarded so limits can be changed
// while pollers call allow/capacity/consume concurrently.
type rateLimiter struct {
	mu      sync.RWMutex
	buckets map[core.Queue]*rateBucket
	limits  map[core.Queue]RateLimit
}

// newRateLimiter returns an empty (fully unlimited) limiter when no queue has a
// positive rate. It is always non-nil so limits can be enabled at runtime.
func newRateLimiter(limits map[core.Queue]RateLimit, now time.Time) *rateLimiter {
	l := &rateLimiter{
		buckets: make(map[core.Queue]*rateBucket, len(limits)),
		limits:  make(map[core.Queue]RateLimit, len(limits)),
	}

	for q, rl := range limits {
		if rl.PerSecond <= 0 {
			continue
		}

		l.limits[q] = rl
		l.buckets[q] = newRateBucket(rl, now)
	}

	return l
}

// setLimit sets or clears (PerSecond <= 0) the limit for a queue at runtime.
// A changed limit resets the queue's bucket to a full burst so the new rate
// takes effect immediately.
func (l *rateLimiter) setLimit(q core.Queue, rl RateLimit, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if rl.PerSecond <= 0 {
		delete(l.buckets, q)
		delete(l.limits, q)
		return
	}

	l.limits[q] = rl
	l.buckets[q] = newRateBucket(rl, now)
}

func (l *rateLimiter) getLimit(q core.Queue) (RateLimit, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	rl, ok := l.limits[q]
	return rl, ok
}

// allow returns the queues that currently have at least one token, so a poll
// only asks the backend for work it is willing to start. Queues without a
// bucket are always allowed.
func (l *rateLimiter) allow(queues []core.Queue, now time.Time) []core.Queue {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// No queue is limited: return the caller's slice so the unconfigured hot
	// path does not allocate on every claim.
	if len(l.buckets) == 0 {
		return queues
	}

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
	l.mu.RLock()
	defer l.mu.RUnlock()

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
	l.mu.RLock()
	defer l.mu.RUnlock()

	if b, ok := l.buckets[q]; ok {
		b.take(now)
	}
}

// nextTokenWait reports how long until a queue with an empty bucket can start
// another task. It returns 0 when no given queue is throttled, so the caller can
// keep its normal idle wait.
func (l *rateLimiter) nextTokenWait(queues []core.Queue, now time.Time) time.Duration {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var wait time.Duration

	for _, q := range queues {
		b, limited := l.buckets[q]
		if !limited {
			continue
		}

		b.mu.Lock()
		b.refill(now)

		var d time.Duration
		if b.tokens < 1 && b.rate > 0 {
			d = time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		}
		b.mu.Unlock()

		if d <= 0 {
			continue
		}

		if wait == 0 || d < wait {
			wait = d
		}
	}

	return wait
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
