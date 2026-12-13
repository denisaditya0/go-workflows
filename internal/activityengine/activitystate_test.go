package activityengine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/core"
	"github.com/stretchr/testify/require"
)

func TestActivityState_RecordHeartbeat_NoOpWithoutRecorder(t *testing.T) {
	as := NewActivityState("activity", 0, core.NewWorkflowInstance("i", "e"), slog.Default())

	require.NoError(t, as.RecordHeartbeat(context.Background(), "progress"))
}

func TestActivityState_RecordHeartbeat_Throttles(t *testing.T) {
	calls := 0
	as := NewActivityState("activity", 0, core.NewWorkflowInstance("i", "e"), slog.Default())
	as.Heartbeat = func(context.Context, any) error {
		calls++
		return nil
	}
	as.hbInterval = time.Hour

	require.NoError(t, as.RecordHeartbeat(context.Background(), "one"))
	require.NoError(t, as.RecordHeartbeat(context.Background(), "two"))
	require.Equal(t, 1, calls, "second call within the interval must be skipped")
}

func TestActivityState_RecordHeartbeat_PropagatesLeaseLost(t *testing.T) {
	as := NewActivityState("activity", 0, core.NewWorkflowInstance("i", "e"), slog.Default())
	as.Heartbeat = func(context.Context, any) error { return errors.New("lease lost") }
	as.hbInterval = 0 // no throttle

	err := as.RecordHeartbeat(context.Background(), "progress")
	require.EqualError(t, err, "lease lost")
}
