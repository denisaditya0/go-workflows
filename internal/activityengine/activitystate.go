package activityengine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/common/log"
)

// defaultHeartbeatInterval is the minimum time between backend heartbeat writes,
// so an activity that heartbeats in a tight loop does not hammer the database.
const defaultHeartbeatInterval = time.Second

type ActivityState struct {
	ActivityID string
	Attempt    int
	Instance   *core.WorkflowInstance
	Logger     *slog.Logger

	// Heartbeat records progress for this attempt and renews its lease. Nil when
	// the backend does not support heartbeats (for example in the tester).
	Heartbeat func(context.Context, any) error

	hbMu       sync.Mutex
	hbLast     time.Time
	hbInterval time.Duration
}

func NewActivityState(activityID string, attempt int, instance *core.WorkflowInstance, logger *slog.Logger) *ActivityState {
	return &ActivityState{
		ActivityID: activityID,
		Attempt:    attempt,
		Instance:   instance,
		Logger: logger.With(
			log.ActivityIDKey, activityID,
			log.InstanceIDKey, instance.InstanceID,
			log.ExecutionIDKey, instance.ExecutionID,
			log.AttemptKey, attempt,
		),
		hbInterval: defaultHeartbeatInterval,
	}
}

// RecordHeartbeat persists the given progress details, throttled to at most one
// write per interval. A nil Heartbeat function makes this a no-op.
func (as *ActivityState) RecordHeartbeat(ctx context.Context, details any) error {
	if as.Heartbeat == nil {
		return nil
	}

	as.hbMu.Lock()
	if as.hbInterval > 0 && !as.hbLast.IsZero() && time.Since(as.hbLast) < as.hbInterval {
		as.hbMu.Unlock()
		return nil
	}
	as.hbMu.Unlock()

	if err := as.Heartbeat(ctx, details); err != nil {
		// Leave hbLast untouched so a retry after a failure is not throttled
		// into a false success.
		return err
	}

	as.hbMu.Lock()
	as.hbLast = time.Now()
	as.hbMu.Unlock()

	return nil
}

type key int

var activityCtxKey key

func WithActivityState(ctx context.Context, as *ActivityState) context.Context {
	return context.WithValue(ctx, activityCtxKey, as)
}

func GetActivityState(context context.Context) *ActivityState {
	return context.Value(activityCtxKey).(*ActivityState)
}
