package client_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/stretchr/testify/require"
)

// batchTestBackend overrides the operations exercised by batch tests with plain
// function hooks, so concurrent calls do not depend on testify's mock state.
type batchTestBackend struct {
	*mockbackend.MockBackend

	options *engine.Options
	signal  func(context.Context, string, *history.Event) error
	cancel  func(context.Context, *core.WorkflowInstance, *history.Event) error
	remove  func(context.Context, *core.WorkflowInstance) error
}

func newBatchTestBackend() *batchTestBackend {
	return &batchTestBackend{
		MockBackend: &mockbackend.MockBackend{},
		options: engine.ApplyOptions(
			engine.WithConverter(converter.DefaultConverter),
			engine.WithLogger(slog.Default()),
		),
	}
}

func (b *batchTestBackend) Options() *engine.Options { return b.options }

func (b *batchTestBackend) SignalWorkflow(ctx context.Context, instanceID string, event *history.Event) error {
	if b.signal == nil {
		return errors.New("unexpected SignalWorkflow call")
	}
	return b.signal(ctx, instanceID, event)
}

func (b *batchTestBackend) CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error {
	if b.cancel == nil {
		return errors.New("unexpected CancelWorkflowInstance call")
	}
	return b.cancel(ctx, instance, event)
}

func (b *batchTestBackend) RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error {
	if b.remove == nil {
		return errors.New("unexpected RemoveWorkflowInstance call")
	}
	return b.remove(ctx, instance)
}

// batchTestTerminator adds the optional termination capability.
type batchTestTerminator struct {
	*batchTestBackend

	terminate func(context.Context, *core.WorkflowInstance, *history.Event) error
}

func (b *batchTestTerminator) TerminateWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, event *history.Event) error {
	if b.terminate == nil {
		return nil
	}
	return b.terminate(ctx, instance, event)
}

var _ engine.WorkflowTerminator = (*batchTestTerminator)(nil)

type batchCountingMiddleware struct {
	middleware.MiddlewareBase

	signals atomic.Int32
}

func (m *batchCountingMiddleware) SignalWorkflow(ctx context.Context, _ *middleware.SignalWorkflowParams, next func(context.Context) error) error {
	m.signals.Add(1)
	return next(ctx)
}

func TestClient_BatchSignalWorkflow(t *testing.T) {
	ctx := context.Background()
	ids := []string{"one", "two", "three", "four"}

	var mu sync.Mutex
	seen := make(map[string]*history.Event, len(ids))
	b := newBatchTestBackend()
	b.signal = func(_ context.Context, instanceID string, event *history.Event) error {
		mu.Lock()
		seen[instanceID] = event
		mu.Unlock()
		return nil
	}

	mw := &batchCountingMiddleware{}
	c := client.New(b, client.WithMiddleware(mw))

	results, err := c.BatchSignalWorkflow(ctx, ids, "go", "value")
	require.NoError(t, err)
	require.Len(t, results, len(ids))
	for i, id := range ids {
		require.Equal(t, id, results[i].InstanceID)
		require.Empty(t, results[i].ExecutionID)
		require.NoError(t, results[i].Err)
	}
	require.Equal(t, int32(len(ids)), mw.signals.Load(), "middleware must wrap every item")

	require.Len(t, seen, len(ids))
	for _, id := range ids {
		event := seen[id]
		require.NotNil(t, event)
		require.Equal(t, history.EventType_SignalReceived, event.Type)
		attrs, ok := event.Attributes.(*history.SignalReceivedAttributes)
		require.True(t, ok)
		require.Equal(t, "go", attrs.Name)
		require.JSONEq(t, `"value"`, string(attrs.Arg))
	}
}

func TestClient_BatchSignalWorkflow_PartialFailure(t *testing.T) {
	ctx := context.Background()
	errBadOne := errors.New("bad one")
	errBadTwo := errors.New("bad two")

	b := newBatchTestBackend()
	b.signal = func(_ context.Context, instanceID string, _ *history.Event) error {
		switch instanceID {
		case "bad-one":
			return errBadOne
		case "bad-two":
			return errBadTwo
		default:
			return nil
		}
	}
	c := client.New(b)

	results, err := c.BatchSignalWorkflow(ctx, []string{"good", "bad-one", "good-two", "bad-two"}, "go", 1)
	require.Len(t, results, 4)
	require.NoError(t, results[0].Err)
	require.ErrorIs(t, results[1].Err, errBadOne)
	require.NoError(t, results[2].Err)
	require.ErrorIs(t, results[3].Err, errBadTwo)

	var batchErr *client.BatchError
	require.ErrorAs(t, err, &batchErr)
	require.Equal(t, 4, batchErr.Total)
	require.Len(t, batchErr.Failures, 2)
	require.ErrorIs(t, err, errBadOne)
	require.ErrorIs(t, err, errBadTwo)
	require.Contains(t, err.Error(), "2 of 4")
}

func TestClient_BatchSignalWorkflow_Validation(t *testing.T) {
	ctx := context.Background()

	calls := atomic.Int32{}
	b := newBatchTestBackend()
	b.signal = func(context.Context, string, *history.Event) error {
		calls.Add(1)
		return nil
	}
	c := client.New(b)

	results, err := c.BatchSignalWorkflow(ctx, []string{"one"}, strings.Repeat("s", core.MaxSignalNameLength+1), nil)
	require.ErrorIs(t, err, core.ErrSignalNameTooLong)
	require.Nil(t, results)

	results, err = c.BatchSignalWorkflow(ctx, []string{"one"}, "go", make(chan int))
	require.Error(t, err)
	require.ErrorContains(t, err, "converting arguments")
	require.Nil(t, results)

	results, err = c.BatchSignalWorkflow(ctx, nil, "go", 1)
	require.NoError(t, err)
	require.Empty(t, results)

	require.Zero(t, calls.Load(), "no backend call for invalid or empty batches")
}

func TestClient_BatchSignalWorkflow_CanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	calls := atomic.Int32{}
	b := newBatchTestBackend()
	b.signal = func(context.Context, string, *history.Event) error {
		calls.Add(1)
		return nil
	}
	c := client.New(b)

	results, err := c.BatchSignalWorkflow(ctx, []string{"one", "two"}, "go", 1)
	require.Len(t, results, 2)
	require.ErrorIs(t, err, context.Canceled)
	for _, result := range results {
		require.ErrorIs(t, result.Err, context.Canceled)
	}
	require.Zero(t, calls.Load(), "unstarted items must not call the backend")
}

func TestClient_BatchSignalWorkflow_ConcurrencyBound(t *testing.T) {
	ctx := context.Background()
	ids := []string{"a", "b", "c", "d", "e", "f"}

	const concurrency = 2
	started := make(chan struct{}, len(ids))
	release := make(chan struct{})
	var inFlight, maxInFlight atomic.Int32

	b := newBatchTestBackend()
	b.signal = func(context.Context, string, *history.Event) error {
		current := inFlight.Add(1)
		for {
			previous := maxInFlight.Load()
			if current <= previous || maxInFlight.CompareAndSwap(previous, current) {
				break
			}
		}
		started <- struct{}{}
		<-release
		inFlight.Add(-1)
		return nil
	}
	c := client.New(b)

	type outcome struct {
		results []client.BatchResult
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		results, err := c.BatchSignalWorkflow(ctx, ids, "go", 1, client.WithBatchConcurrency(concurrency))
		done <- outcome{results: results, err: err}
	}()

	timeout := time.After(5 * time.Second)
	for range concurrency {
		select {
		case <-started:
		case <-timeout:
			t.Fatal("batch did not start the expected number of concurrent operations")
		}
	}

	require.Equal(t, int32(concurrency), maxInFlight.Load(), "no more than the configured concurrency may run at once")
	close(release)

	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Len(t, got.results, len(ids))
		for i, id := range ids {
			require.Equal(t, id, got.results[i].InstanceID)
			require.NoError(t, got.results[i].Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("batch did not finish")
	}
	require.LessOrEqual(t, maxInFlight.Load(), int32(concurrency))
}

func TestClient_BatchCancelWorkflowInstances(t *testing.T) {
	ctx := context.Background()
	instances := []*core.WorkflowInstance{
		core.NewWorkflowInstance("one", "exec-one"),
		core.NewWorkflowInstance("two", "exec-two"),
		core.NewWorkflowInstance("three", "exec-three"),
	}
	errCancel := errors.New("cancel refused")

	var calls atomic.Int32
	b := newBatchTestBackend()
	b.cancel = func(_ context.Context, instance *core.WorkflowInstance, _ *history.Event) error {
		calls.Add(1)
		if instance.InstanceID == "two" {
			return errCancel
		}
		return nil
	}
	c := client.New(b)

	results, err := c.BatchCancelWorkflowInstances(ctx, instances)
	require.Len(t, results, 3)
	require.Equal(t, int32(3), calls.Load())
	for i, instance := range instances {
		require.Equal(t, instance.InstanceID, results[i].InstanceID)
		require.Equal(t, instance.ExecutionID, results[i].ExecutionID)
	}
	require.NoError(t, results[0].Err)
	require.ErrorIs(t, results[1].Err, errCancel)
	require.NoError(t, results[2].Err)

	var batchErr *client.BatchError
	require.ErrorAs(t, err, &batchErr)
	require.Equal(t, 3, batchErr.Total)
	require.ErrorIs(t, err, errCancel)
}

func TestClient_BatchTerminateWorkflowInstances(t *testing.T) {
	ctx := context.Background()
	instances := []*core.WorkflowInstance{
		core.NewWorkflowInstance("one", "exec-one"),
		core.NewWorkflowInstance("two", "exec-two"),
	}

	var calls atomic.Int32
	var reasonsMu sync.Mutex
	reasons := make(map[string]string, len(instances))
	b := &batchTestTerminator{
		batchTestBackend: newBatchTestBackend(),
		terminate: func(_ context.Context, instance *core.WorkflowInstance, event *history.Event) error {
			calls.Add(1)
			if attrs, ok := event.Attributes.(*history.WorkflowExecutionTerminatedAttributes); ok {
				reasonsMu.Lock()
				reasons[instance.InstanceID] = attrs.Reason
				reasonsMu.Unlock()
			}
			return nil
		},
	}
	c := client.New(b)

	results, err := c.BatchTerminateWorkflowInstances(ctx, instances, "maintenance")
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, int32(2), calls.Load())
	for i, instance := range instances {
		require.Equal(t, instance.InstanceID, results[i].InstanceID)
		require.Equal(t, instance.ExecutionID, results[i].ExecutionID)
		require.NoError(t, results[i].Err)
		require.Equal(t, "maintenance", reasons[instance.InstanceID])
	}
}

func TestClient_BatchTerminateWorkflowInstances_Unsupported(t *testing.T) {
	ctx := context.Background()
	b := newBatchTestBackend()
	c := client.New(b)

	results, err := c.BatchTerminateWorkflowInstances(ctx,
		[]*core.WorkflowInstance{core.NewWorkflowInstance("one", "exec-one")}, "maintenance")
	require.Len(t, results, 1)
	var notSupported engine.ErrNotSupported
	require.ErrorAs(t, results[0].Err, &notSupported)
	require.ErrorAs(t, err, &notSupported)
}

func TestClient_BatchRemoveWorkflowInstances(t *testing.T) {
	ctx := context.Background()
	instances := []*core.WorkflowInstance{
		core.NewWorkflowInstance("finished", "exec-finished"),
		core.NewWorkflowInstance("active", "exec-active"),
	}

	b := newBatchTestBackend()
	b.remove = func(_ context.Context, instance *core.WorkflowInstance) error {
		if instance.InstanceID == "active" {
			return engine.ErrInstanceNotFinished
		}
		return nil
	}
	c := client.New(b)

	results, err := c.BatchRemoveWorkflowInstances(ctx, instances)
	require.Len(t, results, 2)
	require.Equal(t, "finished", results[0].InstanceID)
	require.NoError(t, results[0].Err)
	require.Equal(t, "active", results[1].InstanceID)
	require.ErrorIs(t, results[1].Err, engine.ErrInstanceNotFinished)
	require.ErrorIs(t, err, engine.ErrInstanceNotFinished)
}

func TestClient_BatchNilInstance(t *testing.T) {
	ctx := context.Background()
	instance := core.NewWorkflowInstance("one", "exec-one")

	var cancelled atomic.Int32
	b := newBatchTestBackend()
	b.cancel = func(context.Context, *core.WorkflowInstance, *history.Event) error {
		cancelled.Add(1)
		return nil
	}
	c := client.New(b)

	results, err := c.BatchCancelWorkflowInstances(ctx, []*core.WorkflowInstance{nil, instance})
	require.Len(t, results, 2)
	require.Error(t, results[0].Err)
	require.NoError(t, results[1].Err)
	require.Equal(t, int32(1), cancelled.Load())
	require.Error(t, err)
}
