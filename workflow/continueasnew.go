package workflow

import (
	"github.com/denisaditya0/go-workflows/v2/internal/continueasnew"
)

// ContinueAsNew restarts the current workflow with the given arguments.
func ContinueAsNew(ctx Context, args ...any) error {
	metadata, err := captureMetadata(ctx)
	if err != nil {
		return err
	}

	inputs, err := encodeInputs(ctx, "continue-as-new", args...)
	if err != nil {
		return err
	}

	return continueasnew.NewError(metadata, inputs)
}
