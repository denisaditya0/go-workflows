package worker

import (
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/stretchr/testify/require"
)

// TestNewSchedulerRequiresScheduleStore checks the standalone entry point fails
// cleanly for a backend without schedule support instead of panicking.
func TestNewSchedulerRequiresScheduleStore(t *testing.T) {
	_, err := NewScheduler(&backend.MockBackend{}, nil)
	require.ErrorIs(t, err, ErrSchedulesNotSupported)
}
