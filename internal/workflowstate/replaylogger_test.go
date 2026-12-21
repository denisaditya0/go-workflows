package workflowstate

import (
	"log/slog"
	"testing"

	"uuid"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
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
