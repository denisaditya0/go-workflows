package history

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// eventTypeFixtures pins the numeric value and canonical name of every event
// type. These values are persisted in the event_type column and the JSON "t"
// field, so inserting, deleting, or reordering a value would silently
// reinterpret stored histories. Add a row here for every new event type.
var eventTypeFixtures = []struct {
	value EventType
	want  EventType
	name  string
}{
	{EventType_Unspecified, 0, "Unspecified"},
	{EventType_WorkflowExecutionStarted, 1, "WorkflowExecutionStarted"},
	{EventType_WorkflowExecutionFinished, 2, "WorkflowExecutionFinished"},
	{EventType_WorkflowExecutionContinuedAsNew, 3, "WorkflowExecutionContinuedAsNew"},
	{EventType_WorkflowExecutionTerminated, 4, "WorkflowExecutionTerminated"},
	{EventType_WorkflowExecutionCanceled, 5, "WorkflowExecutionCanceled"},
	{EventType_WorkflowTaskStarted, 6, "WorkflowTaskStarted"},
	{EventType_SubWorkflowScheduled, 7, "SubWorkflowScheduled"},
	{EventType_SubWorkflowCancellationRequested, 8, "SubWorkflowCancellationRequested"},
	{EventType_SubWorkflowCompleted, 9, "SubWorkflowCompleted"},
	{EventType_SubWorkflowFailed, 10, "SubWorkflowFailed"},
	{EventType_ActivityScheduled, 11, "ActivityScheduled"},
	{EventType_ActivityCompleted, 12, "ActivityCompleted"},
	{EventType_ActivityFailed, 13, "ActivityFailed"},
	{EventType_TimerScheduled, 14, "TimerScheduled"},
	{EventType_TimerFired, 15, "TimerFired"},
	{EventType_TimerCanceled, 16, "TimerCanceled"},
	{EventType_SignalReceived, 17, "SignalReceived"},
	{EventType_SideEffectResult, 18, "SideEffectResult"},
	{EventType_TraceStarted, 19, "TraceStarted"},
}

func TestEventTypeValuesAreStable(t *testing.T) {
	seen := make(map[EventType]string, len(eventTypeFixtures))

	for _, f := range eventTypeFixtures {
		require.Equalf(t, f.want, f.value, "event type %q changed value", f.name)

		if prev, ok := seen[f.value]; ok {
			t.Fatalf("event types %q and %q share numeric value %d", prev, f.name, f.value)
		}
		seen[f.value] = f.name
	}
}

func TestEventTypeNamesMatchRegistry(t *testing.T) {
	require.Len(t, eventTypeNames, len(eventTypeFixtures),
		"eventTypeNames must have exactly one entry per event type")

	for _, f := range eventTypeFixtures {
		require.Equalf(t, f.name, f.value.String(), "String() for %q", f.name)
		require.Equalf(t, f.name, eventTypeNames[f.value], "registry entry for %q", f.name)
	}
}

func TestEventTypeStringUnknown(t *testing.T) {
	require.Equal(t, "EventType(9999)", EventType(9999).String())
}

func TestReservedEventTypesAreDisjoint(t *testing.T) {
	// A reserved (retired) value must never be reused by a live event type, and
	// must not be reintroduced into the registry.
	for value, name := range reservedEventTypes {
		_, isLive := eventTypeNames[value]
		require.Falsef(t, isLive, "reserved value %d (%s) is still a live event type", value, name)
	}
}

func TestEventStringIncludesTypeName(t *testing.T) {
	e := NewHistoryEvent(7, time.Now(), EventType_ActivityScheduled, nil)
	require.Equal(t, "ActivityScheduled#7", e.String())
}
