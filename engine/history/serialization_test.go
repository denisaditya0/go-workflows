package history

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRoundtripJSON(t *testing.T) {
	event := NewHistoryEvent(42, time.Now(), EventType_WorkflowExecutionStarted, &ExecutionStartedAttributes{
		Name: "my-workflow",
	})

	b, err := json.Marshal(event)
	require.NoError(t, err)

	var event2 Event
	uerr := json.Unmarshal(b, &event2)
	require.NoError(t, uerr)

	require.Equal(t, event.ID, event2.ID)
	require.Equal(t, event.SequenceID, event2.SequenceID)
	require.Equal(t, event.Type, event2.Type)
	require.Equal(t, event.VisibleAt, event2.VisibleAt)
	require.Equal(t, event.Attributes, event2.Attributes)
}

// Test_DeserializeAttributes_WorkflowExecutionTerminated reproduces a live bug:
// DeserializeAttributes has no case for EventType_WorkflowExecutionTerminated, so
// reading history/result of a terminated workflow fails with
// "unknown event type when deserializing attributes".
func Test_DeserializeAttributes_WorkflowExecutionTerminated(t *testing.T) {
	raw, err := SerializeAttributes(&WorkflowExecutionTerminatedAttributes{Reason: "forced"})
	require.NoError(t, err)

	attr, err := DeserializeAttributes(EventType_WorkflowExecutionTerminated, raw)
	require.NoError(t, err, "WorkflowExecutionTerminated must be deserializable")

	terminated, ok := attr.(*WorkflowExecutionTerminatedAttributes)
	require.True(t, ok, "unexpected attribute type %T", attr)
	require.Equal(t, "forced", terminated.Reason)
}

// Test_CheckAttributeSize verifies the read-side bound rejects oversized blobs
// before json.Unmarshal can allocate for them.
func Test_CheckAttributeSize(t *testing.T) {
	require.NoError(t, CheckAttributeSize(make([]byte, MaxAttributeBytes)))

	err := CheckAttributeSize(make([]byte, MaxAttributeBytes+1))
	require.ErrorIs(t, err, ErrAttributeTooLarge)

	_, err = DeserializeAttributes(EventType_SignalReceived, make([]byte, MaxAttributeBytes+1))
	require.ErrorIs(t, err, ErrAttributeTooLarge, "deserialization must apply the same bound")
}
