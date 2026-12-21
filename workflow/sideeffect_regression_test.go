package workflow

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
	"github.com/stretchr/testify/require"
)

type failingToConverter struct{ converter.Converter }

func (failingToConverter) To(v interface{}) (payload.Payload, error) {
	return nil, errors.New("conversion failed")
}

// Test_SideEffect_ConversionFailureIsNotOverwrittenBySuccess reproduces a live bug:
// SideEffect sets the future error when cv.To fails but then keeps going and calls
// future.Set(r, nil), overwriting the error with success.
func Test_SideEffect_ConversionFailureIsNotOverwrittenBySuccess(t *testing.T) {
	wf := workflowstate.NewWorkflowState(core.NewWorkflowInstance("se", ""), slog.Default(), clock.New())

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, failingToConverter{})
	ctx = workflowstate.WithWorkflowState(ctx, wf)

	var (
		gotVal string
		gotErr error
	)
	c := sync.NewCoroutine(ctx, func(ctx Context) error {
		f := SideEffect[string](ctx, func(ctx Context) string { return "ok" })
		gotVal, gotErr = f.Get(ctx)
		return nil
	})
	c.Execute()

	require.True(t, c.Finished())
	require.Error(t, gotErr, "a SideEffect conversion error must not be replaced by success")
	require.Contains(t, gotErr.Error(), "conversion failed")
	require.Empty(t, gotVal)
}
