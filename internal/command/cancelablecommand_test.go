package command

import (
	"testing"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

// TestCancelableCommand_CancelPendingThenDone reproduces the panic when a
// cancelable command is canceled (Committed -> CancelPending) and then a
// completion event arrives for the same command in the same workflow task.
// Done must accept CancelPending and invoke whenDone.
func TestCancelableCommand_CancelPendingThenDone(t *testing.T) {
	parent := core.NewWorkflowInstance("parent", "execution")
	c := NewScheduleSubWorkflowCommand(1, parent, core.QueueDefault, "child", "workflow", nil, nil)

	require.NotNil(t, c.Execute(clock.NewMock()))
	require.Equal(t, CommandState_Committed, c.State())

	c.Cancel()
	require.Equal(t, CommandState_CancelPending, c.State())

	doneCalled := false
	c.WhenDone(func() { doneCalled = true })

	require.NotPanics(t, func() {
		c.Done()
	})
	require.Equal(t, CommandState_Done, c.State())
	require.True(t, doneCalled)
}
