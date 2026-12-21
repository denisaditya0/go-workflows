package workflowstate

import (
	"log/slog"
	"testing"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/stretchr/testify/require"
	"uuid"
)

func Test_ReplayLogger_With(t *testing.T) {
	i := core.NewWorkflowInstance(uuid.New().String(), "")
	wfState := NewWorkflowState(i, slog.Default(), clock.New())

	with := wfState.Logger().With(slog.String("foo", "bar"))
	require.IsType(t, &replayHandler{}, with.Handler())
}

func Test_ReplayLogger_WithGroup(t *testing.T) {
	i := core.NewWorkflowInstance(uuid.New().String(), "")
	wfState := NewWorkflowState(i, slog.Default(), clock.New())

	with := wfState.Logger().WithGroup("group_name")
	require.IsType(t, &replayHandler{}, with.Handler())
}
