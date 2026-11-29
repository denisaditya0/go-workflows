package workflow

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/backend/payload"
	a "github.com/denisaditya0/go-workflows/internal/args"
	"github.com/denisaditya0/go-workflows/internal/common/fn"
	"github.com/denisaditya0/go-workflows/internal/contextvalue"
)

// resolveWorkflowName returns the registered name for wf. A string is treated as
// an already-resolved name; a function is resolved through its Go name.
func resolveWorkflowName(wf Workflow) string {
	if name, ok := wf.(string); ok {
		return name
	}
	return fn.Name(wf)
}

// validateWorkflowArgs resolves wf's registered name and, for function workflows,
// verifies that args match its parameters.
func validateWorkflowArgs(wf Workflow, args ...any) (string, error) {
	name := resolveWorkflowName(wf)
	if _, ok := wf.(string); ok {
		return name, nil
	}
	if err := a.ParamsMatch(wf, args...); err != nil {
		return "", err
	}
	return name, nil
}

// captureMetadata builds workflow metadata by letting the context propagators on
// ctx inject their values.
func captureMetadata(ctx Context) (*Metadata, error) {
	md := &Metadata{}
	if err := injectFromWorkflow(ctx, md, propagators(ctx)); err != nil {
		return nil, fmt.Errorf("injecting workflow context: %w", err)
	}
	return md, nil
}

// encodeInputs converts workflow arguments to payloads using the context's
// converter. kind is used in the error message (e.g. "activity").
func encodeInputs(ctx Context, kind string, args ...any) ([]payload.Payload, error) {
	inputs, err := a.ArgsToInputs(contextvalue.Converter(ctx), args...)
	if err != nil {
		return nil, fmt.Errorf("converting %s input: %w", kind, err)
	}
	return inputs, nil
}
