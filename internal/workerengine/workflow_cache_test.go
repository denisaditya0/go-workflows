package workerengine

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/middleware"
	"github.com/denisaditya0/go-workflows/workflow/executor"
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
	b := &backend.MockBackend{}
	opts := backend.ApplyOptions()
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

	task := &backend.WorkflowTask{WorkflowInstance: core.NewWorkflowInstance("instance", "execution")}
	result := &executor.ExecutionResult{State: core.WorkflowInstanceStateActive}

	require.Error(t, tw.Complete(context.Background(), result, task))
	require.Len(t, fc.evicted, 1, "the cached executor must be evicted when the commit fails")
	require.Equal(t, task.WorkflowInstance, fc.evicted[0])
}

// TestWorkflowTaskWorker_ExecuteEvictsCacheOnError verifies that an executor which
// may have been partially advanced by a failed execution is evicted.
func TestWorkflowTaskWorker_ExecuteEvictsCacheOnError(t *testing.T) {
	b := &backend.MockBackend{}
	opts := backend.ApplyOptions()
	b.On("Metrics").Return(opts.Metrics)

	fc := &recordingCache{}
	tw := &WorkflowTaskWorker{
		backend:     b,
		logger:      slog.Default(),
		cache:       fc,
		middlewares: middleware.Middlewares{cancelingWorkflowMiddleware{}},
	}

	task := &backend.WorkflowTask{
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
