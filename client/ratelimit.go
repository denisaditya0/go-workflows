package client

// QueueRateLimit caps how many activity tasks one worker starts per second for a
// queue. It is a token bucket: Burst tasks may start back-to-back after an idle
// period, then the rate is held to PerSecond.
//
// The limit is per worker process: with N workers the effective ceiling is N
// times the configured rate. Size accordingly, or run a single dedicated worker
// for a strict global cap.
//
// Queues without a limit are unlimited. A change takes effect on the next poll
// and resets the queue's burst bucket.
type QueueRateLimit struct {
	// PerSecond is the sustained rate. Fractional values are allowed (0.5 starts
	// one task every two seconds). Values <= 0 disable the limit for this queue.
	PerSecond float64

	// Burst is the maximum number of tasks that may start back-to-back. Values
	// below 1 are treated as 1.
	Burst int
}
