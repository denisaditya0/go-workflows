package history

import (
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

func TestGrouping_MultipleEventsSameInstance(t *testing.T) {
	id := uuid.New().String()
	instance := core.NewWorkflowInstance(id, "exid")

	r := EventsByWorkflowInstance([]*WorkflowEvent{
		{
			WorkflowInstance: instance,
			HistoryEvent:     NewPendingEvent(time.Now(), EventType_SubWorkflowScheduled, &SubWorkflowScheduledAttributes{}),
		},
		{
			WorkflowInstance: instance,
			HistoryEvent:     NewPendingEvent(time.Now(), EventType_SignalReceived, &SubWorkflowScheduledAttributes{}),
		},
	})

	require.Len(t, r, 1)
	require.Len(t, r[*instance], 2)
	require.Equal(t, EventType_SubWorkflowScheduled, r[*instance][0].HistoryEvent.Type)
	require.Equal(t, EventType_SignalReceived, r[*instance][1].HistoryEvent.Type)
}
