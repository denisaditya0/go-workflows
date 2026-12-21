package worker

import (
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/stretchr/testify/require"
)

// TestNewSchedulerRequiresScheduleStore checks the standalone entry point fails
// cleanly for a backend without schedule support instead of panicking.
func TestNewSchedulerRequiresScheduleStore(t *testing.T) {
	_, err := NewScheduler(&mockbackend.MockBackend{}, nil)
	require.ErrorIs(t, err, ErrSchedulesNotSupported)
}
