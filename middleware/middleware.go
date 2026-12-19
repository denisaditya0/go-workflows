// Package middleware defines optional extension points around go-workflows.
//
// There are two distinct kinds of extension point:
//
//   - Middleware wraps an operation. It receives the operation's parameters and
//     a next function; it must call next to continue, and may run code before and
//     after. This is the place for instrumentation, tracing adapters, logging,
//     retries of client calls, and similar concerns.
//
//   - Hook observes events. It is a pure callback with no control over
//     execution: it cannot veto, short-circuit, delay, or modify anything. This is
//     the place for event streams, metrics, and audit logs.
//
// Both extension points are optional. An empty (or nil) Middlewares and an empty
// (or nil) Hooks slice are valid and add no overhead beyond a function call.
//
// # Outcomes and short-circuits
//
// Task middleware can observe the outcome after next returns: WorkflowTaskParams
// and ActivityTaskParams carry Err (the execution error) and Result. An activity
// failure is converted to an ActivityFailed event by the worker, so Err is the
// only way to see it.
//
// Middleware must call next. Returning without it aborts the attempt with
// ErrShortCircuit; the task is left for its lease to retry and is not counted as
// a workflow failure. Do not use the chain to veto or skip work.
//
// # Determinism
//
// Middleware and hooks are deliberately kept out of the deterministic workflow
// execution. A workflow task replay must produce the exact same commands and
// events as the original execution; anything that could change that belongs in
// neither extension point.
//
// Concretely:
//
//   - Hooks are invoked for events only once they have been committed to the
//     backend, never while replaying history. They must not write to the
//     backend or emit workflow commands.
//   - Middleware receives read-only parameters. It must not mutate the task or
//     params, and it must not make work derived from them depend on
//     non-deterministic values that the workflow code would later replay.
//
// # Forward compatibility
//
// Embed the base struct that corresponds to the interface you are implementing:
//
//	type myMiddleware struct {
//		middleware.MiddlewareBase
//	}
//
//	func (m *myMiddleware) ExecuteActivity(ctx context.Context, params *middleware.ActivityTaskParams, next func(context.Context) error) error {
//		// ...
//		return next(ctx)
//	}
//
// and pass a pointer to your struct. New methods can then be added to the
// interfaces in future releases without breaking existing implementations, since
// the embedded base supplies them.
package middleware

import (
	"context"
	"errors"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow/executor"
)

// ErrShortCircuit is returned by task execution when a middleware returns without
// calling next. The attempt is abandoned without counting as a workflow failure;
// the task is retried after its lease expires. Middleware must call next — do not
// use the chain to veto work.
var ErrShortCircuit = errors.New("middleware short-circuited task execution")

// Middleware wraps operations at the edges of the engine: control-plane calls
// made through the client, and task execution performed by a worker.
//
// A middleware is the outermost of a chain, and must call next to continue. The
// parameters passed to a middleware are read-only.
//
// Middleware must not be added to, removed from, or reorder the events a
// workflow task produces; that would break replay.
type Middleware interface {
	// CreateWorkflowInstance wraps client.Client.CreateWorkflowInstance.
	//
	// Instance, Queue, Name, Inputs, and Metadata are populated before the
	// middleware is invoked.
	CreateWorkflowInstance(ctx context.Context, params *CreateWorkflowInstanceParams, next func(context.Context) error) error

	// CancelWorkflowInstance wraps client.Client.CancelWorkflowInstance.
	CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, next func(context.Context) error) error

	// TerminateWorkflowInstance wraps client.Client.TerminateWorkflowInstance.
	// Unlike cancel, it does not require the workflow to cooperate; an auth or
	// tenancy policy that gates it belongs here.
	TerminateWorkflowInstance(ctx context.Context, params *TerminateWorkflowInstanceParams, next func(context.Context) error) error

	// RemoveWorkflowInstance wraps client.Client.RemoveWorkflowInstance.
	RemoveWorkflowInstance(ctx context.Context, params *RemoveWorkflowInstanceParams, next func(context.Context) error) error

	// RemoveWorkflowInstances wraps client.Client.RemoveWorkflowInstances.
	RemoveWorkflowInstances(ctx context.Context, params *RemoveWorkflowInstancesParams, next func(context.Context) error) error

	// SignalWorkflow wraps client.Client.SignalWorkflow.
	SignalWorkflow(ctx context.Context, params *SignalWorkflowParams, next func(context.Context) error) error

	// ExecuteWorkflowTask wraps one workflow task executed on a worker. It runs
	// outside the deterministic replay: the task is already materialized from
	// history and the workflow code executes underneath it.
	//
	// Result is nil when the middleware is invoked and is populated by next.
	ExecuteWorkflowTask(ctx context.Context, params *WorkflowTaskParams, next func(context.Context) error) error

	// ExecuteActivity wraps one activity execution on a worker.
	//
	// Result is zero when the middleware is invoked and is populated by next.
	ExecuteActivity(ctx context.Context, params *ActivityTaskParams, next func(context.Context) error) error
}

// CreateWorkflowInstanceParams carries the inputs of a create call.
type CreateWorkflowInstanceParams struct {
	// Instance is the instance that will be created.
	Instance *core.WorkflowInstance

	// Queue is the queue the instance is created in.
	Queue core.Queue

	// Name is the registered workflow name.
	Name string

	// Inputs are the already-converted workflow arguments.
	Inputs []payload.Payload

	// Metadata is the initial workflow metadata, including anything injected by
	// the configured context propagators.
	Metadata *metadata.WorkflowMetadata
}

// SignalWorkflowParams carries the inputs of a signal call.
type SignalWorkflowParams struct {
	// InstanceID is the ID of the instance being signaled.
	InstanceID string

	// Name is the signal name.
	Name string

	// Arg is the already-converted signal argument.
	Arg payload.Payload
}

// WorkflowTaskParams carries a workflow task and its execution result.
type WorkflowTaskParams struct {
	// Task is the workflow task being executed.
	Task *backend.WorkflowTask

	// Err is the execution error reported by next. It is nil while the
	// middleware runs before next and is set after next returns. A non-nil Err
	// means the attempt failed (and may be retried or quarantined by the worker).
	Err error

	// Result is populated by next. It is nil while the middleware runs before
	// next and is set after next returns successfully.
	Result *executor.ExecutionResult
}

// ActivityTaskParams carries an activity task and its execution result.
type ActivityTaskParams struct {
	// Task is the activity task being executed.
	Task *backend.ActivityTask

	// Err is the execution error reported by next, set together with Result.
	// A nil Err with a nil Result means next has not run (or the activity
	// returned no payload).
	Err error

	// Result is populated by next. It is zero while the middleware runs before
	// next and is set after next returns successfully.
	Result payload.Payload
}

// TerminateWorkflowInstanceParams carries the inputs of a terminate call.
type TerminateWorkflowInstanceParams struct {
	// Instance is the instance being terminated.
	Instance *core.WorkflowInstance

	// Reason is recorded on the terminated history event.
	Reason string
}

// RemoveWorkflowInstanceParams carries the inputs of a single remove call.
type RemoveWorkflowInstanceParams struct {
	// Instance is the instance being removed. It must be terminal.
	Instance *core.WorkflowInstance
}

// RemoveWorkflowInstancesParams carries the inputs of a bulk remove call.
type RemoveWorkflowInstancesParams struct {
	// Options selects which finished instances are removed.
	Options []backend.RemovalOption
}

// MiddlewareBase is an embeddable no-op Middleware. Embed it in your own struct
// so that future additions to Middleware do not break your code.
//
//	type myMiddleware struct {
//		middleware.MiddlewareBase
//	}
type MiddlewareBase struct{}

var _ Middleware = (*MiddlewareBase)(nil)

// CreateWorkflowInstance implements Middleware.
func (MiddlewareBase) CreateWorkflowInstance(ctx context.Context, _ *CreateWorkflowInstanceParams, next func(context.Context) error) error {
	return next(ctx)
}

// CancelWorkflowInstance implements Middleware.
func (MiddlewareBase) CancelWorkflowInstance(ctx context.Context, _ *core.WorkflowInstance, next func(context.Context) error) error {
	return next(ctx)
}

// TerminateWorkflowInstance implements Middleware.
func (MiddlewareBase) TerminateWorkflowInstance(ctx context.Context, _ *TerminateWorkflowInstanceParams, next func(context.Context) error) error {
	return next(ctx)
}

// RemoveWorkflowInstance implements Middleware.
func (MiddlewareBase) RemoveWorkflowInstance(ctx context.Context, _ *RemoveWorkflowInstanceParams, next func(context.Context) error) error {
	return next(ctx)
}

// RemoveWorkflowInstances implements Middleware.
func (MiddlewareBase) RemoveWorkflowInstances(ctx context.Context, _ *RemoveWorkflowInstancesParams, next func(context.Context) error) error {
	return next(ctx)
}

// SignalWorkflow implements Middleware.
func (MiddlewareBase) SignalWorkflow(ctx context.Context, _ *SignalWorkflowParams, next func(context.Context) error) error {
	return next(ctx)
}

// ExecuteWorkflowTask implements Middleware.
func (MiddlewareBase) ExecuteWorkflowTask(ctx context.Context, _ *WorkflowTaskParams, next func(context.Context) error) error {
	return next(ctx)
}

// ExecuteActivity implements Middleware.
func (MiddlewareBase) ExecuteActivity(ctx context.Context, _ *ActivityTaskParams, next func(context.Context) error) error {
	return next(ctx)
}

// Middlewares is an ordered chain of Middleware. The first element is outermost:
// it is entered first and exits last. Nil entries are skipped.
//
// A nil or empty Middlewares is a no-op and simply calls next.
type Middlewares []Middleware

var _ Middleware = Middlewares(nil)

// CreateWorkflowInstance implements Middleware.
func (mws Middlewares) CreateWorkflowInstance(ctx context.Context, params *CreateWorkflowInstanceParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.CreateWorkflowInstance(ctx, params, func(ctx context.Context) error {
		return rest.CreateWorkflowInstance(ctx, params, next)
	})
}

// CancelWorkflowInstance implements Middleware.
func (mws Middlewares) CancelWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.CancelWorkflowInstance(ctx, instance, func(ctx context.Context) error {
		return rest.CancelWorkflowInstance(ctx, instance, next)
	})
}

// TerminateWorkflowInstance implements Middleware.
func (mws Middlewares) TerminateWorkflowInstance(ctx context.Context, params *TerminateWorkflowInstanceParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.TerminateWorkflowInstance(ctx, params, func(ctx context.Context) error {
		return rest.TerminateWorkflowInstance(ctx, params, next)
	})
}

// RemoveWorkflowInstance implements Middleware.
func (mws Middlewares) RemoveWorkflowInstance(ctx context.Context, params *RemoveWorkflowInstanceParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.RemoveWorkflowInstance(ctx, params, func(ctx context.Context) error {
		return rest.RemoveWorkflowInstance(ctx, params, next)
	})
}

// RemoveWorkflowInstances implements Middleware.
func (mws Middlewares) RemoveWorkflowInstances(ctx context.Context, params *RemoveWorkflowInstancesParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.RemoveWorkflowInstances(ctx, params, func(ctx context.Context) error {
		return rest.RemoveWorkflowInstances(ctx, params, next)
	})
}

// SignalWorkflow implements Middleware.
func (mws Middlewares) SignalWorkflow(ctx context.Context, params *SignalWorkflowParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.SignalWorkflow(ctx, params, func(ctx context.Context) error {
		return rest.SignalWorkflow(ctx, params, next)
	})
}

// ExecuteWorkflowTask implements Middleware.
func (mws Middlewares) ExecuteWorkflowTask(ctx context.Context, params *WorkflowTaskParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.ExecuteWorkflowTask(ctx, params, func(ctx context.Context) error {
		return rest.ExecuteWorkflowTask(ctx, params, next)
	})
}

// ExecuteActivity implements Middleware.
func (mws Middlewares) ExecuteActivity(ctx context.Context, params *ActivityTaskParams, next func(context.Context) error) error {
	mw, rest := nextNonNil(mws)
	if mw == nil {
		return next(ctx)
	}

	return mw.ExecuteActivity(ctx, params, func(ctx context.Context) error {
		return rest.ExecuteActivity(ctx, params, next)
	})
}

// nextNonNil returns the first non-nil middleware and everything after it.
func nextNonNil(mws Middlewares) (Middleware, Middlewares) {
	for i, mw := range mws {
		if mw != nil {
			return mw, mws[i+1:]
		}
	}

	return nil, nil
}
