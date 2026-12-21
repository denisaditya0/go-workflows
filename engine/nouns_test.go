package engine_test

import (
	"testing"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

// The engine re-exports the noun set so a Backend signature can be named through
// engine alone. These assignments fail at compile time if an alias is dropped.
func TestNounsAreAliases(t *testing.T) {
	var q engine.Queue = engine.QueueDefault
	require.Equal(t, core.Queue("default"), q)

	var state engine.WorkflowInstanceState = engine.WorkflowInstanceStateActive
	require.Equal(t, core.WorkflowInstanceStateActive, state)

	var metadata engine.WorkflowMetadata = engine.WorkflowMetadata{"k": "v"}
	require.Equal(t, core.WorkflowMetadata{"k": "v"}, metadata)

	var wfi *engine.WorkflowInstance = engine.NewWorkflowInstance("instance", "execution")
	require.Equal(t, "instance", wfi.InstanceID)
	require.ErrorIs(t, engine.ErrSignalNameTooLong, core.ErrSignalNameTooLong)
	require.NoError(t, engine.ValidateInstanceID("instance"))
	require.NoError(t, engine.ValidQueue(engine.Queue("queue1")))
}
