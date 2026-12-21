package workflow

import (
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/propagation"
)

// ContextPropagator carries values across the client/worker boundary and into
// workflow context. It is an alias so the canonical definition can live in
// propagation (which the backend can import) without changing user code.
type ContextPropagator = propagation.ContextPropagator

func injectFromWorkflow(ctx Context, metadata *Metadata, propagators []ContextPropagator) error {
	for _, propagator := range propagators {
		err := propagator.InjectFromWorkflow(ctx, metadata)
		if err != nil {
			return err
		}
	}

	return nil
}

func propagators(ctx Context) []ContextPropagator {
	propagators, ok := ctx.Value(contextvalue.PropagatorsCtxKey).([]ContextPropagator)
	if !ok {
		return nil
	}

	return propagators
}
