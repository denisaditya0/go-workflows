package workerengine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

// drainBlockingTaskWorker hands out one task that ignores cancellation.
type drainBlockingTaskWorker struct {
	mu      sync.Mutex
	issued  bool
	started chan struct{}
	release chan struct{}
}

func newdrainBlockingTaskWorker() *drainBlockingTaskWorker {
	return &drainBlockingTaskWorker{started: make(chan struct{}), release: make(chan struct{})}
}

func (w *drainBlockingTaskWorker) Start(context.Context, []core.Queue) error { return nil }

func (w *drainBlockingTaskWorker) Get(context.Context, []core.Queue) (*testTask, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.issued {
		return nil, nil
	}
	w.issued = true

	return &testTask{ID: 1}, nil
}

func (w *drainBlockingTaskWorker) GetBatch(context.Context, []core.Queue, int) ([]*testTask, error) {
	return nil, nil
}

func (w *drainBlockingTaskWorker) Extend(context.Context, *testTask) error { return nil }

func (w *drainBlockingTaskWorker) Execute(context.Context, *testTask) (*testResult, error) {
	close(w.started)
	<-w.release

	return &testResult{}, nil
}

func (w *drainBlockingTaskWorker) Complete(context.Context, *testResult, *testTask) error { return nil }

// TestWorker_DrainTimeoutBoundsShutdown verifies shutdown returns at the drain
// deadline even when a task ignores cancellation, instead of blocking forever.
func TestWorker_DrainTimeoutBoundsShutdown(t *testing.T) {
	tw := newdrainBlockingTaskWorker()
	t.Cleanup(func() { close(tw.release) })

	w := NewWorker(createMockBackend(), tw, &WorkerOptions{
		Pollers:          1,
		MaxParallelTasks: 1,
		PollingInterval:  time.Millisecond,
		DrainTimeout:     50 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, w.Start(ctx))

	<-tw.started
	cancel()

	start := time.Now()
	require.NoError(t, w.WaitForCompletion())
	require.Less(t, time.Since(start), time.Second,
		"shutdown must be bounded by DrainTimeout plus one grace period")
}

// panickingTaskWorker panics on its first task, then reports that it processed
// a later one.
type panickingTaskWorker struct {
	mu     sync.Mutex
	issued int
	second chan struct{}
}

func (w *panickingTaskWorker) Start(context.Context, []core.Queue) error { return nil }

func (w *panickingTaskWorker) Get(context.Context, []core.Queue) (*testTask, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.issued++
	if w.issued > 2 {
		return nil, nil
	}

	return &testTask{ID: w.issued}, nil
}

func (w *panickingTaskWorker) GetBatch(context.Context, []core.Queue, int) ([]*testTask, error) {
	return nil, nil
}

func (w *panickingTaskWorker) Extend(context.Context, *testTask) error { return nil }

func (w *panickingTaskWorker) Execute(_ context.Context, task *testTask) (*testResult, error) {
	if task.ID == 1 {
		panic("task execution panicked")
	}

	close(w.second)

	return &testResult{}, nil
}

func (w *panickingTaskWorker) Complete(context.Context, *testResult, *testTask) error { return nil }

// TestWorker_TaskPanicDoesNotCrashWorker verifies a panic inside task processing
// is recovered and the worker keeps processing other tasks.
func TestWorker_TaskPanicDoesNotCrashWorker(t *testing.T) {
	tw := &panickingTaskWorker{second: make(chan struct{})}

	w := NewWorker(createMockBackend(), tw, &WorkerOptions{
		Pollers:          1,
		MaxParallelTasks: 2,
		PollingInterval:  time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	require.NoError(t, w.Start(ctx))

	select {
	case <-tw.second:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not process the next task after a panic")
	}

	cancel()
	require.NoError(t, w.WaitForCompletion())
}
