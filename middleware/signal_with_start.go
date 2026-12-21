package middleware

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
)

// SignalWithStartParams carries the inputs of client.Client.SignalWithStart.
type SignalWithStartParams struct {
	// Instance is the execution the client asked to start; its execution ID is
	// only used if a new execution is created.
	Instance *core.WorkflowInstance

	Queue    core.Queue
	Name     string
	Inputs   []payload.Payload
	Metadata *core.WorkflowMetadata

	SignalName    string
	SignalPayload payload.Payload

	// Target and Created are set by the client after the backend call. Target is
	// the execution that received the signal (the new one when Created is true,
	// otherwise the active one). A middleware that returns without calling next
	// leaves them unset.
	Target  *core.WorkflowInstance
	Created bool
}

// SignalWithStartMiddleware is the optional extension a Middleware can implement
// to observe Client.SignalWithStart. Middlewares that do not implement it are
// skipped, so adding this hook does not change the Middleware interface.
type SignalWithStartMiddleware interface {
	SignalWithStart(ctx context.Context, params *SignalWithStartParams, next func(context.Context) error) error
}

// SignalWithStart chains the middlewares that implement SignalWithStartMiddleware,
// preserving order. It is a no-op when none do.
func (mws Middlewares) SignalWithStart(ctx context.Context, params *SignalWithStartParams, next func(context.Context) error) error {
	for i, mw := range mws {
		if mw == nil {
			continue
		}

		sw, ok := mw.(SignalWithStartMiddleware)
		if !ok {
			continue
		}

		return sw.SignalWithStart(ctx, params, func(ctx context.Context) error {
			return mws[i+1:].SignalWithStart(ctx, params, next)
		})
	}

	return next(ctx)
}
