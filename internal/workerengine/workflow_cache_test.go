package workerengine

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor/cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type recordingCache struct {
	evicted []*core.WorkflowInstance
}

func (c *recordingCache) Store(context.Context, *core.WorkflowInstance, executor.WorkflowExecutor) error {
	return nil
}

func (c *recordingCache) Evict(_ context.Context, instance *core.WorkflowInstance) error {
	c.evicted = append(c.evicted, instance)
	return nil
}

func (c *recordingCache) Get(context.Context, *core.WorkflowInstance) (executor.WorkflowExecutor, bool, error) {
	return nil, false, nil
}

func (c *recordingCache) StartEviction(context.Context) {}

type cancelingWorkflowMiddleware struct {
	middleware.MiddlewareBase
}

func (cancelingWorkflowMiddleware) ExecuteWorkflowTask(context.Context, *middleware.WorkflowTaskParams, func(context.Context) error) error {
	return context.Canceled
}

// TestWorkflowTaskWorker_CompleteEvictsCacheOnCommitError verifies that when
// CompleteWorkflowTask fails the cached executor is evicted, so the retry replays
// committed history instead of failing with "older history than current state".
func TestWorkflowTaskWorker_CompleteEvictsCacheOnCommitError(t *testing.T) {
	b := &mockbackend.MockBackend{}
	opts := engine.ApplyOptions()
	b.On("Metrics").Return(opts.Metrics)
	b.On("CompleteWorkflowTask",
		mock.Anything, mock.Anything, mock.Anything,
		mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).Return(assert.AnError)

	fc := &recordingCache{}
	tw := &WorkflowTaskWorker{
		backend: b,
		logger:  slog.Default(),
		cache:   fc,
	}

	task := &engine.WorkflowTask{WorkflowInstance: core.NewWorkflowInstance("instance", "execution")}
	result := &executor.ExecutionResult{State: core.WorkflowInstanceStateActive}

	require.Error(t, tw.Complete(context.Background(), result, task))
	require.Len(t, fc.evicted, 1, "the cached executor must be evicted when the commit fails")
	require.Equal(t, task.WorkflowInstance, fc.evicted[0])
}

// TestWorkflowTaskWorker_ExecuteEvictsCacheOnError verifies that an executor which
// may have been partially advanced by a failed execution is evicted.
func TestWorkflowTaskWorker_ExecuteEvictsCacheOnError(t *testing.T) {
	b := &mockbackend.MockBackend{}
	opts := engine.ApplyOptions()
	b.On("Metrics").Return(opts.Metrics)

	fc := &recordingCache{}
	tw := &WorkflowTaskWorker{
		backend:     b,
		logger:      slog.Default(),
		cache:       fc,
		middlewares: middleware.Middlewares{cancelingWorkflowMiddleware{}},
	}

	task := &engine.WorkflowTask{
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		NewEvents: []*history.Event{
			history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionStarted,
				&history.ExecutionStartedAttributes{Name: "wf"}),
		},
	}

	_, err := tw.Execute(context.Background(), task)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, fc.evicted, 1, "the cached executor must be evicted when execution errors")
}

type acquiringTestCache struct {
	exec         executor.WorkflowExecutor
	acquired     atomic.Int32
	releaseCalls atomic.Int32
	released     atomic.Bool
}

func (c *acquiringTestCache) Store(context.Context, *core.WorkflowInstance, executor.WorkflowExecutor) error {
	return nil
}

func (c *acquiringTestCache) Evict(context.Context, *core.WorkflowInstance) error { return nil }

func (c *acquiringTestCache) Get(context.Context, *core.WorkflowInstance) (executor.WorkflowExecutor, bool, error) {
	return nil, false, nil
}

func (c *acquiringTestCache) StartEviction(context.Context) {}

func (c *acquiringTestCache) Acquire(
	_ context.Context,
	_ *core.WorkflowInstance,
	_ func() (executor.WorkflowExecutor, error),
) (executor.WorkflowExecutor, func(), error) {
	c.acquired.Add(1)
	return c.exec, func() {
		c.released.Store(true)
		c.releaseCalls.Add(1)
	}, nil
}

type releaseCheckingExecutor struct {
	released *atomic.Bool
	executed atomic.Bool
}

func (e *releaseCheckingExecutor) ExecuteTask(context.Context, *engine.WorkflowTask) (*executor.ExecutionResult, error) {
	e.executed.Store(true)
	if e.released.Load() {
		return nil, assert.AnError
	}
	return &executor.ExecutionResult{State: core.WorkflowInstanceStateActive}, nil
}

func (e *releaseCheckingExecutor) Close() {}

// TestWorkflowTaskWorker_ExecutePinsExecutor verifies the worker acquires a
// pinned executor and only releases it after ExecuteTask returns.
func TestWorkflowTaskWorker_ExecutePinsExecutor(t *testing.T) {
	b := &mockbackend.MockBackend{}
	opts := engine.ApplyOptions()
	b.On("Metrics").Return(opts.Metrics)

	fakeExec := &releaseCheckingExecutor{}
	ac := &acquiringTestCache{exec: fakeExec}
	fakeExec.released = &ac.released

	tw := &WorkflowTaskWorker{
		backend:     b,
		logger:      slog.Default(),
		cache:       ac,
		middlewares: middleware.Middlewares{},
	}

	task := &engine.WorkflowTask{
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		NewEvents: []*history.Event{
			history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionStarted,
				&history.ExecutionStartedAttributes{Name: "wf"}),
		},
	}

	result, err := tw.Execute(context.Background(), task)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, fakeExec.executed.Load())
	require.Equal(t, int32(1), ac.acquired.Load())
	require.Equal(t, int32(1), ac.releaseCalls.Load(), "executor must be released after ExecuteTask")
	require.True(t, ac.released.Load())
}

// recordingMetrics records cache eviction counters so a test can wait for the
// asynchronous ttlcache eviction callback to run.
type recordingMetrics struct {
	evictions atomic.Int32
}

func (m *recordingMetrics) Counter(name string, _ metrics.Tags, _ int64) {
	if name == metrickeys.WorkflowInstanceCacheEviction {
		m.evictions.Add(1)
	}
}

func (*recordingMetrics) Distribution(string, metrics.Tags, float64) {}
func (*recordingMetrics) Gauge(string, metrics.Tags, int64)          {}
func (*recordingMetrics) Timing(string, metrics.Tags, time.Duration) {}
func (m *recordingMetrics) WithTags(metrics.Tags) metrics.Client     { return m }

// blockingExecutor keeps ExecuteTask in flight until the test releases it and
// records whether Close happened while the task was still executing.
type blockingExecutor struct {
	started              chan struct{}
	unblock              chan struct{}
	once                 sync.Once
	executing            atomic.Bool
	closed               atomic.Bool
	closedWhileExecuting atomic.Bool
}

func newBlockingExecutor() *blockingExecutor {
	return &blockingExecutor{started: make(chan struct{}), unblock: make(chan struct{})}
}

func (e *blockingExecutor) ExecuteTask(context.Context, *engine.WorkflowTask) (*executor.ExecutionResult, error) {
	e.executing.Store(true)
	close(e.started)
	<-e.unblock
	e.executing.Store(false)

	return &executor.ExecutionResult{State: core.WorkflowInstanceStateActive}, nil
}

func (e *blockingExecutor) Close() {
	if e.executing.Load() {
		e.closedWhileExecuting.Store(true)
	}
	e.closed.Store(true)
}

func (e *blockingExecutor) proceed() {
	e.once.Do(func() { close(e.unblock) })
}

// TestWorkflowTaskWorker_TTLEvictionDefersCloseWhileTaskRuns guards the
// eviction-mid-task race: the executor cache expires a workflow while the
// worker is inside ExecuteTask. Eviction must defer Close until the worker
// releases the executor, because Close ends the workflow coroutine.
func TestWorkflowTaskWorker_TTLEvictionDefersCloseWhileTaskRuns(t *testing.T) {
	b := &mockbackend.MockBackend{}
	opts := engine.ApplyOptions()
	b.On("Metrics").Return(opts.Metrics)

	rec := &recordingMetrics{}
	lc := cache.NewWorkflowExecutorLRUCache(rec, 128, 20*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go lc.StartEviction(ctx)

	exec := newBlockingExecutor()
	t.Cleanup(exec.proceed)

	instance := core.NewWorkflowInstance("instance", "execution")
	require.NoError(t, lc.Store(ctx, instance, exec))

	tw := &WorkflowTaskWorker{
		backend:     b,
		logger:      slog.Default(),
		cache:       lc,
		middlewares: middleware.Middlewares{},
	}

	task := &engine.WorkflowTask{
		WorkflowInstance: instance,
		NewEvents: []*history.Event{
			history.NewPendingEvent(time.Now(), history.EventType_WorkflowExecutionStarted,
				&history.ExecutionStartedAttributes{Name: "wf"}),
		},
	}

	done := make(chan error, 1)
	go func() {
		_, err := tw.Execute(ctx, task)
		done <- err
	}()

	<-exec.started

	// Wait for the TTL eviction to run while the task still holds the executor.
	require.Eventually(t, func() bool { return rec.evictions.Load() > 0 }, 2*time.Second, 5*time.Millisecond,
		"the cached executor should be evicted by its TTL")
	require.False(t, exec.closedWhileExecuting.Load(), "the executor must not be closed while ExecuteTask is in flight")
	require.False(t, exec.closed.Load())

	exec.proceed()
	require.NoError(t, <-done)

	require.Eventually(t, exec.closed.Load, 2*time.Second, 5*time.Millisecond,
		"the evicted executor must be closed once the task releases it")
}
