package engine_test

import (
	"testing"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

// The engine re-exports the noun set so a Backend signature can be named through
// engine alone. Passing them to these helpers proves the aliases at compile time
// without redundant explicit variable types.
func asQueue(q engine.Queue) core.Queue                                 { return q }
func asState(s engine.WorkflowInstanceState) core.WorkflowInstanceState { return s }
func asMetadata(m engine.WorkflowMetadata) core.WorkflowMetadata        { return m }
func asInstance(i *engine.WorkflowInstance) *core.WorkflowInstance      { return i }

func TestNounsAreAliases(t *testing.T) {
	require.Equal(t, core.Queue("default"), asQueue(engine.QueueDefault))
	require.Equal(t, core.WorkflowInstanceStateActive, asState(engine.WorkflowInstanceStateActive))
	require.Equal(t, core.WorkflowMetadata{"k": "v"}, asMetadata(engine.WorkflowMetadata{"k": "v"}))
	require.Equal(t, "instance", asInstance(engine.NewWorkflowInstance("instance", "execution")).InstanceID)

	require.NoError(t, engine.ValidateInstanceID("instance"))
	require.NoError(t, engine.ValidQueue(engine.Queue("queue1")))
	require.ErrorIs(t, engine.ErrSignalNameTooLong, core.ErrSignalNameTooLong)
}
