package workflow

import (
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	a "github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
)

// resolveWorkflowName returns the registered name for wf. A string is treated as
// an already-resolved name; a function is resolved through its Go name.
func resolveWorkflowName(wf Workflow) string {
	if name, ok := wf.(string); ok {
		return name
	}
	return fn.Name(wf)
}

// ResolveWorkflowName returns the registered name for wf, rejecting a nil
// workflow or an empty name. It mirrors the validation performed when launching
// a workflow from a workflow context.
func ResolveWorkflowName(wf Workflow) (string, error) {
	if name, ok := wf.(string); ok {
		if name == "" {
			return "", errors.New("workflow name must not be empty")
		}
		return name, nil
	}
	if wf == nil {
		return "", errors.New("workflow must be set")
	}
	return resolveWorkflowName(wf), nil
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
	return EncodeInputs(contextvalue.Converter(ctx), kind, args...)
}

// EncodeInputs converts workflow arguments to payloads using converter. kind is
// used in the error message (e.g. "activity").
func EncodeInputs(converter converter.Converter, kind string, args ...any) ([]payload.Payload, error) {
	inputs, err := a.ArgsToInputs(converter, args...)
	if err != nil {
		return nil, fmt.Errorf("converting %s input: %w", kind, err)
	}
	return inputs, nil
}
