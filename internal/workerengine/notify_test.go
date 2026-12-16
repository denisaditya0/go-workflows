package workerengine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func Test_applyNotifyDefaults(t *testing.T) {
	t.Run("enables backoff when notifications are present", func(t *testing.T) {
		o := &WorkerOptions{PollingInterval: 200 * time.Millisecond}

		applyNotifyDefaults(o, make(chan struct{}))

		require.Equal(t, defaultNotifyMaxPollingInterval, o.MaxPollingInterval)
		require.InDelta(t, 2.0, o.BackoffMultiplier, 1e-9)
	})

	t.Run("no-op without notifications", func(t *testing.T) {
		o := &WorkerOptions{PollingInterval: 200 * time.Millisecond}

		applyNotifyDefaults(o, nil)

		require.Zero(t, o.MaxPollingInterval)
		require.Zero(t, o.BackoffMultiplier)
	})

	t.Run("preserves user settings", func(t *testing.T) {
		o := &WorkerOptions{
			PollingInterval:    200 * time.Millisecond,
			MaxPollingInterval: 5 * time.Second,
			BackoffMultiplier:  3,
		}

		applyNotifyDefaults(o, make(chan struct{}))

		require.Equal(t, 5*time.Second, o.MaxPollingInterval)
		require.InDelta(t, 3.0, o.BackoffMultiplier, 1e-9)
	})
}
