package activity

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/internal/activityengine"
)

// ErrLeaseLost is returned by Heartbeat when the activity's lease is no longer
// held by this worker (for example it expired and another worker picked the
// activity up). Long-running activities should stop work when they observe it.
var ErrLeaseLost = engine.ErrActivityLeaseLost

// Heartbeat records progress for the currently executing activity attempt and
// renews its lease. details can be any value the workflow converter can encode
// (typically a small struct describing how far the activity got).
//
// Writes are throttled to at most once per second, so it is safe to call in a
// loop; calls inside the throttle window return nil without a backend write.
//
// Heartbeat is a no-op (returns nil) when the backend does not persist
// heartbeats, for example via tester.WithActivityTestState.
func Heartbeat(ctx context.Context, details any) error {
	return activityengine.GetActivityState(ctx).RecordHeartbeat(ctx, details)
}
