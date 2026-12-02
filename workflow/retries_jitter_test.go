package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func Test_retryJitter(t *testing.T) {
	base := time.Second
	first := time.Unix(1700000000, 0).UTC()

	seen := map[time.Duration]struct{}{}
	for attempt := 0; attempt < 50; attempt++ {
		j := retryJitter(base, first, attempt)

		require.GreaterOrEqual(t, j, 850*time.Millisecond)
		require.LessOrEqual(t, j, 1150*time.Millisecond)
		require.Equal(t, j, retryJitter(base, first, attempt), "jitter must be deterministic")

		seen[j] = struct{}{}
	}

	require.Greater(t, len(seen), 1, "jitter should vary across attempts")
	require.Zero(t, retryJitter(0, first, 1))
}
