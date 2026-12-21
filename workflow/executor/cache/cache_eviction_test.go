package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/stretchr/testify/require"
)

type countingExecutor struct {
	closes atomic.Int32
}

func (e *countingExecutor) ExecuteTask(context.Context, *engine.WorkflowTask) (*executor.ExecutionResult, error) {
	return &executor.ExecutionResult{State: core.WorkflowInstanceStateActive}, nil
}

func (e *countingExecutor) Close() {
	e.closes.Add(1)
}

func acquireCounting(t *testing.T, c *lruCache, i *core.WorkflowInstance, e *countingExecutor) func() {
	t.Helper()

	got, release, err := c.Acquire(context.Background(), i, func() (executor.WorkflowExecutor, error) {
		return e, nil
	})
	require.NoError(t, err)
	require.Same(t, e, got)
	return release
}

// Test_Cache_EvictDefersCloseWhileAcquired verifies that an explicit eviction of
// an in-use executor does not Close it until the task releases it.
func Test_Cache_EvictDefersCloseWhileAcquired(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 10, time.Minute)
	i := core.NewWorkflowInstance("instanceID", "executionID")
	e := &countingExecutor{}

	release := acquireCounting(t, c, i, e)

	require.NoError(t, c.Evict(context.Background(), i))
	require.Equal(t, int32(0), e.closes.Load(), "executor must not be closed while acquired")

	release()
	require.Equal(t, int32(1), e.closes.Load(), "executor must be closed when the last holder releases")

	// release is idempotent.
	release()
	require.Equal(t, int32(1), e.closes.Load())
}

// Test_Cache_ExpiryDefersCloseWhileAcquired verifies TTL eviction (processed
// asynchronously by ttlcache) also defers Close until the task releases.
func Test_Cache_ExpiryDefersCloseWhileAcquired(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 10, 5*time.Millisecond)
	i := core.NewWorkflowInstance("instanceID", "executionID")
	e := &countingExecutor{}

	release := acquireCounting(t, c, i, e)

	time.Sleep(15 * time.Millisecond)
	c.c.DeleteExpired()

	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.entries) == 0
	}, time.Second, time.Millisecond)
	require.Equal(t, int32(0), e.closes.Load(), "expired executor must not be closed while acquired")

	release()
	require.Equal(t, int32(1), e.closes.Load())
}

// Test_Cache_CapacityEvictionDefersCloseWhileAcquired verifies capacity-driven
// eviction also waits for the in-flight task to release the executor.
func Test_Cache_CapacityEvictionDefersCloseWhileAcquired(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 1, time.Minute)
	i1 := core.NewWorkflowInstance("instance1", "execution1")
	i2 := core.NewWorkflowInstance("instance2", "execution2")
	e1 := &countingExecutor{}
	e2 := &countingExecutor{}

	release1 := acquireCounting(t, c, i1, e1)
	release2 := acquireCounting(t, c, i2, e2)
	defer release2()

	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.entries[getKey(i1)] == nil
	}, time.Second, time.Millisecond)
	require.Equal(t, int32(0), e1.closes.Load(), "capacity-evicted executor must not be closed while acquired")

	release1()
	require.Equal(t, int32(1), e1.closes.Load())
}

// Test_Cache_StoreReplaceDefersCloseWhileAcquired verifies that replacing a
// cached executor (Store with a different executor) does not close the old one
// while a task still holds it.
func Test_Cache_StoreReplaceDefersCloseWhileAcquired(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 10, time.Minute)
	i := core.NewWorkflowInstance("instanceID", "executionID")
	e1 := &countingExecutor{}
	e2 := &countingExecutor{}

	release := acquireCounting(t, c, i, e1)

	require.NoError(t, c.Store(context.Background(), i, e2))
	require.Equal(t, int32(0), e1.closes.Load(), "replaced executor must not be closed while acquired")

	got, ok, err := c.Get(context.Background(), i)
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, e2, got, "the replacement must be the cached executor")

	release()
	require.Equal(t, int32(1), e1.closes.Load(), "replaced executor must be closed when the last holder releases")
}

// Test_Cache_AcquireReusesEntry verifies a cached entry is returned and pinned
// without invoking create, and that release keeps it available for the next
// acquisition.
func Test_Cache_AcquireReusesEntry(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 10, time.Minute)
	i := core.NewWorkflowInstance("instanceID", "executionID")
	e := &countingExecutor{}

	var creates int
	create := func() (executor.WorkflowExecutor, error) {
		creates++
		return e, nil
	}

	got, release, err := c.Acquire(context.Background(), i, create)
	require.NoError(t, err)
	require.Same(t, e, got)
	release()
	require.Equal(t, int32(0), e.closes.Load(), "released cached entry must stay alive")

	got, release, err = c.Acquire(context.Background(), i, create)
	require.NoError(t, err)
	require.Same(t, e, got)
	require.Equal(t, 1, creates, "second acquisition must reuse the cached executor")
	release()
}

// Test_Cache_PinUntilExtendsTTL verifies executor pinning keeps an entry alive
// past its idle TTL (used when a workflow's next task is a future timer).
func Test_Cache_PinUntilExtendsTTL(t *testing.T) {
	c := NewWorkflowExecutorLRUCache(metrics.NewNoopMetricsClient(), 10, 10*time.Millisecond)
	i := core.NewWorkflowInstance("instanceID", "executionID")
	e := &countingExecutor{}

	require.NoError(t, c.Store(context.Background(), i, e))
	require.NoError(t, c.PinUntil(context.Background(), i, time.Now().Add(time.Hour)))

	time.Sleep(30 * time.Millisecond)
	c.c.DeleteExpired()

	got, ok, err := c.Get(context.Background(), i)
	require.NoError(t, err)
	require.True(t, ok, "a pinned entry must survive its original TTL")
	require.Same(t, e, got)

	// Unknown instances are a no-op rather than an error.
	require.NoError(t, c.PinUntil(context.Background(), core.NewWorkflowInstance("missing", "missing"), time.Now().Add(time.Hour)))
}
