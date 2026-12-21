package backend

import (
	"context"
	"errors"

	"github.com/denisaditya0/go-workflows/v2/backend/payload"
)

// ErrActivityLeaseLost is returned by ActivityHeartbeatRecorder when the
// activity's lease is no longer held by this worker — for example because the
// lease expired and another worker picked the activity up. Activities should
// stop doing work when they observe it.
var ErrActivityLeaseLost = errors.New("activity lease lost")

// ActivityHeartbeatRecorder is implemented by backends that persist activity
// heartbeats. Recording a heartbeat stores the latest progress details and
// renews the activity's lease in the same round-trip, so a long-running
// activity can report progress and stay owned without a separate extend call.
//
// Backends that do not implement it simply receive no heartbeats; activity
// code that calls activity.Heartbeat then observes a nil error.
type ActivityHeartbeatRecorder interface {
	RecordActivityHeartbeat(ctx context.Context, task *ActivityTask, details payload.Payload) error
}
