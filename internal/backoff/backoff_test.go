package backoff

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextDoublesAndCaps(t *testing.T) {
	p := Policy{Initial: time.Second, Max: 30 * time.Second}

	require.Equal(t, time.Second, p.Start())
	require.Equal(t, 2*time.Second, p.Next(time.Second))
	require.Equal(t, 4*time.Second, p.Next(2*time.Second))
	require.Equal(t, 30*time.Second, p.Next(16*time.Second))
	require.Equal(t, 30*time.Second, p.Next(30*time.Second))
}

func TestNextCustomMultiplier(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Multiplier: 1.5}

	require.Equal(t, 150*time.Millisecond, p.Next(100*time.Millisecond))
	require.Equal(t, 225*time.Millisecond, p.Next(150*time.Millisecond))
}

func TestNextNoInitialOrCurrent(t *testing.T) {
	require.Equal(t, time.Duration(0), Policy{}.Next(0))
	require.Equal(t, 5*time.Second, Policy{}.Next(5*time.Second), "a disabled policy must not change the delay")
}
