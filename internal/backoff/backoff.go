// Package backoff grows a retry delay between attempts. It is intentionally
// small: the hand-rolled retry loops (notification reconnect, chain hand-offs)
// shared the same double-and-cap arithmetic, so it lives here instead of being
// copied. Jitter and attempt counting stay with the caller.
package backoff

import "time"

// Policy describes an exponential delay.
type Policy struct {
	// Initial is the first delay. A non-positive value makes Next return the
	// current delay unchanged, so a disabled retry loop cannot spin faster.
	Initial time.Duration

	// Max caps the delay. Zero means no cap.
	Max time.Duration

	// Multiplier grows the delay. Values <= 1 mean two, matching the loops this
	// replaced.
	Multiplier float64
}

// Start returns the first delay.
func (p Policy) Start() time.Duration {
	return p.Initial
}

// Next returns the delay after the current one.
func (p Policy) Next(current time.Duration) time.Duration {
	if p.Initial <= 0 || current <= 0 {
		return current
	}

	multiplier := p.Multiplier
	if multiplier <= 1 {
		multiplier = 2
	}

	next := time.Duration(float64(current) * multiplier)
	if p.Max > 0 && next > p.Max {
		next = p.Max
	}

	return next
}
