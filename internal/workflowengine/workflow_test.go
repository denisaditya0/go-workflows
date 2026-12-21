package workflowengine

import (
	"reflect"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/stretchr/testify/require"
)

func Test_Workflow_WrapsPanic(t *testing.T) {
	f := func() {
		panic("wf panic")
	}

	w := func(ctx sync.Context) error {
		f()

		return nil
	}

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)

	wf := newWorkflow(reflect.ValueOf(w))
	err := wf.Execute(ctx, nil)
	require.NoError(t, err)

	for !wf.Completed() {
		require.NoError(t, wf.Continue())
	}

	wfErr := wf.Error()
	require.Error(t, wfErr)
	var panicErr *workflowerrors.PanicError
	require.ErrorAs(t, wfErr, &panicErr)
	require.NotContains(t, panicErr.Error(), "goroutine",
		"the persisted message must not embed a stack trace")
	require.NotEmpty(t, panicErr.Stack(), "the stack is still available in-process for logging")
}
