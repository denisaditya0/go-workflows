package workerengine

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/stretchr/testify/require"
)

// pinDueBackend is a MockBackend that answers the optional per-instance due hint.
type pinDueBackend struct {
	*mockbackend.MockBackend
	due time.Time
}

func (b *pinDueBackend) NextWorkflowTaskDueForInstance(context.Context, *core.WorkflowInstance) (time.Time, error) {
	return b.due, nil
}

// pinCache records PinUntil calls.
type pinCache struct {
	mu    sync.Mutex
	pins  int
	until time.Time
}

func (c *pinCache) Store(context.Context, *core.WorkflowInstance, executor.WorkflowExecutor) error {
	return nil
}

func (c *pinCache) Evict(context.Context, *core.WorkflowInstance) error { return nil }

func (c *pinCache) Get(context.Context, *core.WorkflowInstance) (executor.WorkflowExecutor, bool, error) {
	return nil, false, nil
}

func (c *pinCache) StartEviction(context.Context) {}

func (c *pinCache) PinUntil(_ context.Context, _ *core.WorkflowInstance, until time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pins++
	c.until = until
	return nil
}

func newPinTestWorker(modelsDue time.Time, cache executor.Cache, window time.Duration) *WorkflowTaskWorker {
	return &WorkflowTaskWorker{
		backend:   &pinDueBackend{MockBackend: &mockbackend.MockBackend{}, due: modelsDue},
		cache:     cache,
		logger:    slog.Default(),
		pinWindow: window,
	}
}

// TestWorkflowTaskWorker_PinsUntilNextDue verifies an active workflow's executor
// is pinned until its next due task (plus a delivery margin).
func TestWorkflowTaskWorker_PinsUntilNextDue(t *testing.T) {
	due := time.Now().Add(5 * time.Minute)
	cache := &pinCache{}
	w := newPinTestWorker(due, cache, time.Hour)

	w.pinExecutorUntilNextTask(context.Background(), core.NewWorkflowInstance("i", "e"), slog.Default())

	require.Equal(t, 1, cache.pins)
	require.WithinDuration(t, due.Add(pinMargin), cache.until, time.Second)
}

// TestWorkflowTaskWorker_PinWindowCapsDue verifies the pin window is an upper
// bound: a workflow sleeping for days does not hold its executor for days.
func TestWorkflowTaskWorker_PinWindowCapsDue(t *testing.T) {
	cache := &pinCache{}
	w := newPinTestWorker(time.Now().Add(48*time.Hour), cache, time.Hour)

	start := time.Now()
	w.pinExecutorUntilNextTask(context.Background(), core.NewWorkflowInstance("i", "e"), slog.Default())

	require.Equal(t, 1, cache.pins)
	require.WithinDuration(t, start.Add(time.Hour), cache.until, 2*time.Second)
}

// TestWorkflowTaskWorker_PinNoOps verifies the no-op paths: no window, no due
// time, or a cache that does not support pinning.
func TestWorkflowTaskWorker_PinNoOps(t *testing.T) {
	ctx := context.Background()
	instance := core.NewWorkflowInstance("i", "e")

	for _, tc := range []struct {
		name   string
		worker *WorkflowTaskWorker
	}{
		{"no pin window", newPinTestWorker(time.Now().Add(time.Minute), &pinCache{}, 0)},
		{"nothing due", newPinTestWorker(time.Time{}, &pinCache{}, time.Hour)},
		{"cache without pinner", &WorkflowTaskWorker{
			backend:   &pinDueBackend{MockBackend: &mockbackend.MockBackend{}, due: time.Now().Add(time.Minute)},
			cache:     &noPinCache{},
			logger:    slog.Default(),
			pinWindow: time.Hour,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotPanics(t, func() {
				tc.worker.pinExecutorUntilNextTask(ctx, instance, slog.Default())
			})
		})
	}
}

// noPinCache implements Cache but not Pinner.
type noPinCache struct{}

func (noPinCache) Store(context.Context, *core.WorkflowInstance, executor.WorkflowExecutor) error {
	return nil
}
func (noPinCache) Evict(context.Context, *core.WorkflowInstance) error { return nil }
func (noPinCache) Get(context.Context, *core.WorkflowInstance) (executor.WorkflowExecutor, bool, error) {
	return nil, false, nil
}
func (noPinCache) StartEviction(context.Context) {}
