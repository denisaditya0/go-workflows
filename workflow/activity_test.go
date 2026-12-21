package workflow

import (
	"log/slog"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowstate"
	"github.com/stretchr/testify/require"
)

func Test_executeActivity_ResultMismatch(t *testing.T) {
	a := func(ctx Context) (int, error) {
		return 42, nil
	}

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)
	ctx = workflowstate.WithWorkflowState(
		ctx,
		workflowstate.NewWorkflowState(
			core.NewWorkflowInstance("a", ""), slog.Default(), clock.New()),
	)

	c := sync.NewCoroutine(ctx, func(ctx Context) error {
		f := executeActivity[string](ctx, DefaultActivityOptions, 1, time.Time{}, a)
		_, err := f.Get(ctx)
		require.Error(t, err)

		return nil
	})

	c.Execute()
	require.True(t, c.Finished())
}
func Test_executeActivity_ParamMismatch(t *testing.T) {
	a := func(ctx Context, s string, n int) (int, error) {
		return 42, nil
	}

	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)
	ctx = workflowstate.WithWorkflowState(
		ctx,
		workflowstate.NewWorkflowState(
			core.NewWorkflowInstance("a", ""), slog.Default(), clock.New()),
	)

	c := sync.NewCoroutine(ctx, func(ctx Context) error {
		f := executeActivity[int](ctx, DefaultActivityOptions, 1, time.Time{}, a)
		_, err := f.Get(ctx)
		require.Error(t, err)

		return nil
	})

	c.Execute()
	require.True(t, c.Finished())
}

func Test_executeActivity_NameAsString(t *testing.T) {
	ctx := sync.Background()
	ctx = contextvalue.WithConverter(ctx, converter.DefaultConverter)
	ctx = workflowstate.WithWorkflowState(
		ctx,
		workflowstate.NewWorkflowState(
			core.NewWorkflowInstance("actName", ""), slog.Default(), clock.New()),
	)

	c := sync.NewCoroutine(ctx, func(ctx Context) error {
		executeActivity[int](ctx, DefaultActivityOptions, 1, time.Time{}, "actName", "foo", 1)
		return nil
	})

	c.Execute()

	require.NoError(t, c.Error())
	require.True(t, c.Finished())
}
