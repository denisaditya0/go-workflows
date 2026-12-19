package history

import (
	"encoding/json"
	"errors"
	"fmt"
)

// MaxAttributeBytes bounds one serialized attribute or promoted blob read from
// storage. Writes are bounded by backend.Options.MaxPayloadSize; this is defense
// in depth for legacy or out-of-band rows, so a huge blob is rejected before
// json.Unmarshal allocates for it.
const MaxAttributeBytes = 8 << 20 // 8 MiB

// ErrAttributeTooLarge is returned when a stored blob exceeds MaxAttributeBytes.
var ErrAttributeTooLarge = errors.New("serialized attributes too large")

// CheckAttributeSize reports ErrAttributeTooLarge when data exceeds
// MaxAttributeBytes.
func CheckAttributeSize(data []byte) error {
	if len(data) > MaxAttributeBytes {
		return fmt.Errorf("%w: %d > %d", ErrAttributeTooLarge, len(data), MaxAttributeBytes)
	}

	return nil
}

func (e *Event) UnmarshalJSON(data []byte) error {
	type Aevent Event
	a := &struct {
		// Attributes allows us to defer unmarshaling the events. Has to match the struct tag in Event
		Attributes json.RawMessage `json:"attr,omitempty"`
		*Aevent
	}{}

	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}

	*e = *(*Event)(a.Aevent)
	attributes, err := DeserializeAttributes(e.Type, a.Attributes)
	if err != nil {
		return err
	}

	e.Attributes = attributes

	return nil
}

func SerializeAttributes(attributes interface{}) ([]byte, error) {
	return json.Marshal(attributes)
}

func DeserializeAttributes(eventType EventType, attributes []byte) (attr interface{}, err error) {
	if err := CheckAttributeSize(attributes); err != nil {
		return nil, err
	}

	switch eventType {
	case EventType_WorkflowExecutionStarted:
		attr = &ExecutionStartedAttributes{}
	case EventType_WorkflowExecutionContinuedAsNew:
		attr = &ExecutionContinuedAsNewAttributes{}
	case EventType_WorkflowExecutionFinished:
		attr = &ExecutionCompletedAttributes{}
	case EventType_WorkflowExecutionCanceled:
		attr = &ExecutionCanceledAttributes{}
	case EventType_WorkflowExecutionTerminated:
		attr = &WorkflowExecutionTerminatedAttributes{}

	case EventType_WorkflowTaskStarted:
		attr = &WorkflowTaskStartedAttributes{}

	case EventType_ActivityScheduled:
		attr = &ActivityScheduledAttributes{}
	case EventType_ActivityCompleted:
		attr = &ActivityCompletedAttributes{}
	case EventType_ActivityFailed:
		attr = &ActivityFailedAttributes{}

	case EventType_SignalReceived:
		attr = &SignalReceivedAttributes{}

	case EventType_SideEffectResult:
		attr = &SideEffectResultAttributes{}

	case EventType_TraceStarted:
		attr = &TraceStartedAttributes{}

	case EventType_TimerScheduled:
		attr = &TimerScheduledAttributes{}
	case EventType_TimerFired:
		attr = &TimerFiredAttributes{}
	case EventType_TimerCanceled:
		attr = &TimerCanceledAttributes{}

	case EventType_SubWorkflowScheduled:
		attr = &SubWorkflowScheduledAttributes{}
	case EventType_SubWorkflowCancellationRequested:
		attr = &SubWorkflowCancellationRequestedAttributes{}
	case EventType_SubWorkflowCompleted:
		attr = &SubWorkflowCompletedAttributes{}
	case EventType_SubWorkflowFailed:
		attr = &SubWorkflowFailedAttributes{}

	default:
		return nil, errors.New("unknown event type when deserializing attributes")
	}

	err = json.Unmarshal(attributes, &attr)
	return attr, err
}
