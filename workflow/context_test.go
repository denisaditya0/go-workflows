package workflow

import (
	"errors"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/stretchr/testify/require"
)

func TestCause(t *testing.T) {
	myErr := errors.New("my cause")

	ctx, cancel := WithCancelCause(sync.Background())
	require.NoError(t, Cause(ctx))

	cancel(myErr)

	require.ErrorIs(t, ctx.Err(), Canceled)
	require.Equal(t, myErr, Cause(ctx))
}
