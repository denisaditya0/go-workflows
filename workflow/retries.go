package workflow

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"time"

	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
)

type RetryOptions struct {
	// Maximum number of times to retry
	MaxAttempts int

	// Time to wait before first retry
	FirstRetryInterval time.Duration

	// Maximum delay for any individual retry attempt
	MaxRetryInterval time.Duration

	// Coeffecient for calculation the next retry delay
	BackoffCoefficient float64

	// Timeout after which retries are aborted
	RetryTimeout time.Duration
}

var DefaultRetryOptions = RetryOptions{
	MaxAttempts:        3,
	BackoffCoefficient: 1,
}

// WithRetries executes the given function with retries.
func WithRetries[T any](ctx Context, retryOptions RetryOptions, fn func(ctx Context, attempt int) Future[T]) Future[T] {
	// If the context is already canceled, return immediately.
	if ctx.Err() != nil {
		f := sync.NewFuture[T]()
		f.Set(*new(T), ctx.Err())
		return f
	}

	attempt := 0
	firstAttempt := Now(ctx)

	f := fn(ctx, attempt)

	if retryOptions.MaxAttempts <= 1 {
		// Short-circuit if we don't need to retry
		return f
	}

	// Start a separate co-routine for retries
	r := sync.NewFuture[T]()

	Go(ctx, func(ctx Context) {
		var result T
		var err error

		var retryExpiration time.Time
		if retryOptions.RetryTimeout != 0 {
			retryExpiration = firstAttempt.Add(retryOptions.RetryTimeout)
		}

		for {
			// Wait for active operation to finish
			result, err = f.Get(ctx)
			if err == nil {
				break
			}

			// Stop retrying once the caller's context is canceled (for example a
			// schedule-to-close timeout canceled the activity context), and report the
			// cancellation rather than the last attempt's error.
			if ctx.Err() != nil {
				err = ctx.Err()
				break
			}

			attempt++

			if attempt >= retryOptions.MaxAttempts {
				// Reached maximum number of attempts, abort retries
				break
			}

			if err == Canceled {
				break
			}

			// If inner fn indicated that we shouldn't retry, abort retries
			if !workflowerrors.CanRetry(err) {
				break
			}

			backoffDuration := time.Duration(float64(retryOptions.FirstRetryInterval) * math.Pow(retryOptions.BackoffCoefficient, float64(attempt)))
			backoffDuration = retryJitter(backoffDuration, firstAttempt, attempt)
			if retryOptions.MaxRetryInterval > 0 {
				backoffDuration = time.Duration(math.Min(float64(backoffDuration), float64(retryOptions.MaxRetryInterval)))
			}

			if !retryExpiration.IsZero() && Now(ctx).Add(backoffDuration).After(retryExpiration) {
				// Waiting would reach maximum retry time, abort retries
				break
			}

			// Wait before next attempt
			if _, err := ScheduleTimer(ctx, backoffDuration, WithTimerName("Retry-Backoff")).Get(ctx); err != nil {
				r.Set(*new(T), err)
				return
			}

			f = fn(ctx, attempt)
		}

		r.Set(result, err)
	})

	return r
}

// retryJitter spreads a retry delay by ±10%. It is derived deterministically from the
// workflow's first-attempt time and the attempt number, so it is stable across replay
// (jitter must never affect determinism).
func retryJitter(base time.Duration, firstAttempt time.Time, attempt int) time.Duration {
	if base <= 0 {
		return base
	}

	h := fnv.New64a()

	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], uint64(firstAttempt.UnixNano()))
	_, _ = h.Write(ts[:])

	var at [8]byte
	binary.LittleEndian.PutUint64(at[:], uint64(attempt))
	_, _ = h.Write(at[:])

	// h % 2001 maps to [0, 2000]; scale to [-0.1, +0.1].
	factor := 1 + (float64(h.Sum64()%2001)/10000.0 - 0.1)

	jittered := time.Duration(float64(base) * factor)
	if jittered < 0 {
		return 0
	}
	return jittered
}
