package workflowstate

import (
	"log/slog"
	"testing"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/stretchr/testify/require"
)

// Test_SignalChannel_DeliversPendingSignalsInOrder reproduces a live bug:
// GetSignalChannel drains pendingSignals in reverse order, so a workflow receives
// signals newest-first instead of in arrival order.
func Test_SignalChannel_DeliversPendingSignalsInOrder(t *testing.T) {
	wf := NewWorkflowState(core.NewWorkflowInstance("sig", ""), slog.Default(), clock.New())

	first, err := converter.DefaultConverter.To("first")
	require.NoError(t, err)
	second, err := converter.DefaultConverter.To("second")
	require.NoError(t, err)

	require.NoError(t, ReceiveSignal(wf, "orders", first))
	require.NoError(t, ReceiveSignal(wf, "orders", second))

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)

	var got []string
	c := sync.NewCoroutine(ctx, func(ctx sync.Context) error {
		ch := GetSignalChannel[string](ctx, wf, "orders")
		v1, ok := ch.Receive(ctx)
		require.True(t, ok)
		v2, ok := ch.Receive(ctx)
		require.True(t, ok)
		got = []string{v1, v2}
		return nil
	})
	c.Execute()

	require.True(t, c.Finished())
	require.NoError(t, c.Error())
	require.Equal(t, []string{"first", "second"}, got, "pending signals must be delivered in arrival order")
}

// Test_SignalChannel_DoesNotDropSignalsBeyondBuffer reproduces a live bug:
// ReceiveSignal sends with SendNonblocking and ignores the bool, so once the
// 100-slot channel buffer is full, further signals are silently dropped.
func Test_SignalChannel_DoesNotDropSignalsBeyondBuffer(t *testing.T) {
	wf := NewWorkflowState(core.NewWorkflowInstance("sig", ""), slog.Default(), clock.New())

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)

	// Create the channel first; with no pending signals this does not send.
	ch := GetSignalChannel[int](ctx, wf, "numbers")

	const count = 150
	for i := 0; i < count; i++ {
		raw, err := converter.DefaultConverter.To(i)
		require.NoError(t, err)
		require.NoError(t, ReceiveSignal(wf, "numbers", raw))
	}

	received := 0
	for {
		if _, ok := ch.ReceiveNonBlocking(); !ok {
			break
		}
		received++
	}

	require.Equal(t, count, received, "all signals sent to a live channel must be delivered")
}

// Test_SignalChannel_TypeMismatchReturnsError verifies a mismatched signal payload
// is reported to the caller instead of panicking the worker task goroutine.
func Test_SignalChannel_TypeMismatchReturnsError(t *testing.T) {
	wf := NewWorkflowState(core.NewWorkflowInstance("sig", ""), slog.Default(), clock.New())

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)

	_ = GetSignalChannel[int](ctx, wf, "numbers")

	raw, err := converter.DefaultConverter.To("not-an-int")
	require.NoError(t, err)

	var recvErr error
	require.NotPanics(t, func() {
		recvErr = ReceiveSignal(wf, "numbers", raw)
	})
	require.Error(t, recvErr)
	require.Contains(t, recvErr.Error(), "decoding signal")
}

// Test_SignalChannel_PendingDecodeErrorRecorded verifies a malformed pending
// signal (queued before the channel existed) is recorded as a workflow error
// instead of panicking during replay.
func Test_SignalChannel_PendingDecodeErrorRecorded(t *testing.T) {
	wf := NewWorkflowState(core.NewWorkflowInstance("sig", ""), slog.Default(), clock.New())

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)

	raw, err := converter.DefaultConverter.To("not-an-int")
	require.NoError(t, err)
	require.NoError(t, ReceiveSignal(wf, "numbers", raw))

	require.NotPanics(t, func() {
		_ = GetSignalChannel[int](ctx, wf, "numbers")
	})
	require.Error(t, wf.SignalError())
	require.Contains(t, wf.SignalError().Error(), "decoding signal")
}
