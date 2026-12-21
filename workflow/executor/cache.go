package executor

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

type Cache interface {
	Store(ctx context.Context, instance *core.WorkflowInstance, workflow WorkflowExecutor) error
	Evict(ctx context.Context, instance *core.WorkflowInstance) error
	Get(ctx context.Context, instance *core.WorkflowInstance) (WorkflowExecutor, bool, error)
	StartEviction(ctx context.Context)
}

// Pinner is an optional extension to Cache. It lets the worker extend a cached
// executor's lifetime until its next task is due (for example a timer far longer
// than the idle TTL), so the executor is not evicted and replayed in between.
//
// It is advisory: the cache may ignore the request (capacity eviction still
// wins), and PinUntil is a no-op for entries that are not cached.
type Pinner interface {
	PinUntil(ctx context.Context, instance *core.WorkflowInstance, until time.Time) error
}

// AcquiringCache is an optional extension to Cache. A cache that implements it
// lets the workflow worker pin an executor while a task is executing, so that
// TTL or capacity eviction cannot Close the executor mid-task.
//
// Acquire returns a cached executor for instance (pinned against eviction), or
// calls create to build one, stores it, and returns it pinned. The caller must
// call the returned release function when it is done with the executor; eviction
// that races with the task is deferred until release is called. The release
// function is never nil and is safe to call more than once.
type AcquiringCache interface {
	Acquire(
		ctx context.Context,
		instance *core.WorkflowInstance,
		create func() (WorkflowExecutor, error),
	) (WorkflowExecutor, func(), error)
}
