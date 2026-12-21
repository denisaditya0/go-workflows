package metrics

import (
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/internal/metricstest"
	"github.com/stretchr/testify/require"
)

func TestTimerRecordsOnceAsTiming(t *testing.T) {
	rec := metricstest.New()

	timer := NewTimer(rec, "workflows.test.timer", nil)
	timer.Stop()
	timer.Stop()

	require.Equal(t, 1, rec.Count(keys.KindTiming, "workflows.test.timer"),
		"Stop must be idempotent and Timing (not Distribution)")

	events := rec.Events()
	require.Len(t, events, 1)
	require.GreaterOrEqual(t, events[0].Duration, time.Duration(0))
}
