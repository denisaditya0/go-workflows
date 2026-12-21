package backend

import (
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/stretchr/testify/require"
)

func TestWithWorkflowLockTimeout(t *testing.T) {
	timeout := 5 * time.Minute
	option := WithWorkflowLockTimeout(timeout)

	opts := ApplyOptions(option)

	require.Equal(t, timeout, opts.WorkflowLockTimeout)
}

func TestWithMetricsNilKeepsNoop(t *testing.T) {
	opts := ApplyOptions(WithMetrics(nil))
	require.NotNil(t, opts.Metrics, "nil must fall back to the no-op client")
	opts.Metrics.Counter("workflows.test", nil, 1)
}

func TestDefaultMaxHistoryBytes(t *testing.T) {
	opts := ApplyOptions()
	require.Equal(t, int64(64<<20), opts.MaxHistoryBytes,
		"a count-only history bound still permits unbounded bytes")

	disabled := ApplyOptions(WithMaxHistoryBytes(0))
	require.Zero(t, disabled.MaxHistoryBytes)
}

func TestWithActivityLockTimeout(t *testing.T) {
	timeout := 3 * time.Minute
	option := WithActivityLockTimeout(timeout)

	opts := ApplyOptions(option)

	require.Equal(t, timeout, opts.ActivityLockTimeout)
}

func TestWithWorkflowAndActivityLockTimeout(t *testing.T) {
	workflowTimeout := 2 * time.Minute
	activityTimeout := 4 * time.Minute

	opts := ApplyOptions(
		WithWorkflowLockTimeout(workflowTimeout),
		WithActivityLockTimeout(activityTimeout),
	)

	require.Equal(t, workflowTimeout, opts.WorkflowLockTimeout)
	require.Equal(t, activityTimeout, opts.ActivityLockTimeout)
}

func TestDefaultValues(t *testing.T) {
	opts := ApplyOptions()

	// Verify default values are preserved when no options are provided
	require.Equal(t, time.Minute, opts.WorkflowLockTimeout)
	require.Equal(t, time.Minute*2, opts.ActivityLockTimeout)
	require.Equal(t, int64(1<<20), opts.MaxPayloadSize)

	// The default converter enforces the default limit in both directions.
	_, err := opts.Converter.To(make([]byte, 2<<20))
	require.ErrorIs(t, err, converter.ErrPayloadTooLarge)
	require.ErrorIs(t, opts.Converter.From(make([]byte, 2<<20), new(any)), converter.ErrPayloadTooLarge)

	// WithMaxPayloadSize(0) opts out entirely.
	off := ApplyOptions(WithMaxPayloadSize(0))
	require.Zero(t, off.MaxPayloadSize)
	_, err = off.Converter.To(make([]byte, 4<<20))
	require.NoError(t, err)
}

func TestWithMaxPayloadSize(t *testing.T) {
	opts := ApplyOptions(WithMaxPayloadSize(8))
	require.Equal(t, int64(8), opts.MaxPayloadSize)

	// JSON encoding adds quotes: "0123456789" is 12 bytes > 8.
	_, err := opts.Converter.To("0123456789")
	require.ErrorIs(t, err, converter.ErrPayloadTooLarge)

	// "hi" encodes to 4 bytes, within the limit.
	_, err = opts.Converter.To("hi")
	require.NoError(t, err)
}

func TestWithMaxPayloadSize_OrderIndependent(t *testing.T) {
	// A converter supplied after the limit must still be wrapped by Finalize.
	opts := ApplyOptions(WithMaxPayloadSize(8), WithConverter(converter.DefaultConverter))
	_, err := opts.Converter.To("0123456789")
	require.ErrorIs(t, err, converter.ErrPayloadTooLarge)
}

// TestIntegrationWithOtherOptions ensures the new timeout functions can be combined with existing options
func TestIntegrationWithOtherOptions(t *testing.T) {
	workflowTimeout := 30 * time.Second
	activityTimeout := 45 * time.Second
	stickyTimeout := 10 * time.Second
	maxHistorySize := int64(5000)

	opts := ApplyOptions(
		WithWorkflowLockTimeout(workflowTimeout),
		WithActivityLockTimeout(activityTimeout),
		WithStickyTimeout(stickyTimeout),
		WithMaxHistorySize(maxHistorySize),
	)

	require.Equal(t, workflowTimeout, opts.WorkflowLockTimeout)
	require.Equal(t, activityTimeout, opts.ActivityLockTimeout)
	require.Equal(t, stickyTimeout, opts.StickyTimeout)
	require.Equal(t, maxHistorySize, opts.MaxHistorySize)
}
