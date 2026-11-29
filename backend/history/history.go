package history

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

type EventType uint

// Event types are persisted in the event_type column and the JSON "t" field, and
// are used in switch statements. Values are therefore part of the storage format:
// append new types with the next unused value. Never insert, delete, or reorder an
// existing value, as that would silently reinterpret stored histories.
//
// Deprecating a type: keep the constant and its numeric value, mark it with a
// "Deprecated:" doc comment, and leave it in eventTypeNames so historical events
// still render. Only if the constant is eventually deleted should its number be
// recorded in reservedEventTypes so it is never handed to a new event type.
// TestEventTypeValuesAreStable pins every value to catch accidental reuse.
const (
	// EventType_Unspecified is the zero value and means "unknown".
	EventType_Unspecified EventType = 0

	// Workflow has started
	EventType_WorkflowExecutionStarted EventType = 1
	// Workflow has finished
	EventType_WorkflowExecutionFinished EventType = 2
	// Workflow has continued as new
	EventType_WorkflowExecutionContinuedAsNew EventType = 3
	// Workflow has been terminated (not yet used)
	EventType_WorkflowExecutionTerminated EventType = 4
	// Workflow has been canceled
	EventType_WorkflowExecutionCanceled EventType = 5

	// Workflow task has been started. This event is added to the history every time a workflow task is
	// picked up by the worker.
	EventType_WorkflowTaskStarted EventType = 6

	// SubWorkflow has been scheduled
	EventType_SubWorkflowScheduled EventType = 7
	// SubWorkflow cancellation has been requested
	EventType_SubWorkflowCancellationRequested EventType = 8
	// SubWorkflow has completed
	EventType_SubWorkflowCompleted EventType = 9
	// SubWorkflow has failed
	EventType_SubWorkflowFailed EventType = 10

	// Activity task has been scheduled
	EventType_ActivityScheduled EventType = 11
	// Activity task has been completed
	EventType_ActivityCompleted EventType = 12
	// Activity task has failed
	EventType_ActivityFailed EventType = 13

	// Timer has been scheduled
	EventType_TimerScheduled EventType = 14
	// Timer has fired. This is the event received by a workflow when a previously scheduled timer fires.
	EventType_TimerFired EventType = 15
	// Timer has been canceled.
	EventType_TimerCanceled EventType = 16

	// Workflow has received a signal
	EventType_SignalReceived EventType = 17

	// Recorded result of a side-efect
	EventType_SideEffectResult EventType = 18

	// Distributed tracing span has been started
	EventType_TraceStarted EventType = 19
)

// eventTypeNames is the canonical name for every defined event type. It must
// contain an entry for every constant above, including deprecated ones, so that
// historical events keep rendering after a type is retired. Values without an
// entry render as "EventType(<n>)".
var eventTypeNames = map[EventType]string{
	EventType_Unspecified:                      "Unspecified",
	EventType_WorkflowExecutionStarted:         "WorkflowExecutionStarted",
	EventType_WorkflowExecutionFinished:        "WorkflowExecutionFinished",
	EventType_WorkflowExecutionContinuedAsNew:  "WorkflowExecutionContinuedAsNew",
	EventType_WorkflowExecutionTerminated:      "WorkflowExecutionTerminated",
	EventType_WorkflowExecutionCanceled:        "WorkflowExecutionCanceled",
	EventType_WorkflowTaskStarted:              "WorkflowTaskStarted",
	EventType_SubWorkflowScheduled:             "SubWorkflowScheduled",
	EventType_SubWorkflowCancellationRequested: "SubWorkflowCancellationRequested",
	EventType_SubWorkflowCompleted:             "SubWorkflowCompleted",
	EventType_SubWorkflowFailed:                "SubWorkflowFailed",
	EventType_ActivityScheduled:                "ActivityScheduled",
	EventType_ActivityCompleted:                "ActivityCompleted",
	EventType_ActivityFailed:                   "ActivityFailed",
	EventType_TimerScheduled:                   "TimerScheduled",
	EventType_TimerFired:                       "TimerFired",
	EventType_TimerCanceled:                    "TimerCanceled",
	EventType_SignalReceived:                   "SignalReceived",
	EventType_SideEffectResult:                 "SideEffectResult",
	EventType_TraceStarted:                     "TraceStarted",
}

// reservedEventTypes records numeric values whose Go constant has been removed.
// Such a value must never be reused for a new event type. Reserved values are
// intentionally absent from eventTypeNames and render as "EventType(<n>)".
// Nothing is reserved today; add entries here when deleting a retired constant.
var reservedEventTypes = map[EventType]string{}

func (et EventType) String() string {
	if name, ok := eventTypeNames[et]; ok {
		return name
	}
	return fmt.Sprintf("EventType(%d)", int(et))
}

type Event struct {
	// ID is a unique identifier for this event
	ID string `json:"id,omitempty"`

	// SequenceID is a monotonically increasing sequence number this event. It's only set for events that have
	// been executed and are in the history
	SequenceID int64 `json:"sid,omitempty"`

	Type EventType `json:"t,omitempty"`

	Timestamp time.Time `json:"ts,omitempty"`

	// ScheduleEventID is used to correlate events belonging together
	// For example, if an activity is scheduled, ScheduleEventID of the schedule event and the
	// completion/failure event are the same.
	ScheduleEventID int64 `json:"seid,omitempty"`

	// Attributes are event type specific attributes
	Attributes interface{} `json:"attr,omitempty"`

	VisibleAt *time.Time `json:"vat,omitempty"`
}

func (e Event) String() string {
	return fmt.Sprintf("%s#%d", e.Type, e.SequenceID)
}

type HistoryEventOption func(e *Event)

func ScheduleEventID(scheduleEventID int64) HistoryEventOption {
	return func(e *Event) {
		e.ScheduleEventID = scheduleEventID
	}
}

func VisibleAt(visibleAt time.Time) HistoryEventOption {
	return func(e *Event) {
		e.VisibleAt = &visibleAt
	}
}

func NewHistoryEvent(sequenceID int64, timestamp time.Time, eventType EventType, attributes interface{}, opts ...HistoryEventOption) *Event {
	e := &Event{
		ID:         uuid.NewString(),
		SequenceID: sequenceID,
		Type:       eventType,
		Timestamp:  timestamp,
		Attributes: attributes,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

func NewPendingEvent(timestamp time.Time, eventType EventType, attributes interface{}, opts ...HistoryEventOption) *Event {
	return NewHistoryEvent(0, timestamp, eventType, attributes, opts...)
}

func NewWorkflowCancellationEvent(timestamp time.Time) *Event {
	return NewPendingEvent(timestamp, EventType_WorkflowExecutionCanceled, &ExecutionCanceledAttributes{})
}
