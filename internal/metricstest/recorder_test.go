package metricstest

import (
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/stretchr/testify/require"
)

func TestWithTagsMergesWithoutMutation(t *testing.T) {
	rec := New()
	tagged := rec.WithTags(metrics.Tags{"service": "wf"})

	callerTags := metrics.Tags{"queue": "default"}
	child := tagged.WithTags(callerTags)
	child.Counter("test.counter", metrics.Tags{"event": "started"}, 1)

	require.Equal(t, metrics.Tags{"queue": "default"}, callerTags, "WithTags must not mutate the caller's map")

	events := rec.Events()
	require.Len(t, events, 1)
	require.Equal(t, map[string]string{
		"service": "wf",
		"queue":   "default",
		"event":   "started",
	}, events[0].Tags)
}

func TestCountFiltersByKindAndName(t *testing.T) {
	rec := New()
	rec.Counter("a", nil, 1)
	rec.Timing("a", nil, 0)
	rec.Gauge("b", nil, 1)

	require.Equal(t, 1, rec.Count(keys.KindCounter, "a"))
	require.Equal(t, 1, rec.Count(keys.KindTiming, "a"))
	require.Equal(t, 0, rec.Count(keys.KindCounter, "b"))
}
