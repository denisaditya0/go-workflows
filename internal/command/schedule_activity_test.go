package command

import (
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/stretchr/testify/require"
)

func TestScheduleActivityCommand_StateTransitions(t *testing.T) {
	tests := []struct {
		name string
		f    func(t *testing.T, c *ScheduleActivityCommand, clock clock.Clock)
	}{
		{"Execute schedules activity", func(t *testing.T, c *ScheduleActivityCommand, clock clock.Clock) {
			assertExecuteWithEvent(t, c, CommandState_Committed, history.EventType_ActivityScheduled)
		}},
		{"Commit", func(t *testing.T, c *ScheduleActivityCommand, _ clock.Clock) {
			require.Equal(t, CommandState_Pending, c.State())

			c.Commit()
			require.Equal(t, CommandState_Committed, c.State())

			assertExecuteNoEvent(t, c, CommandState_Committed)
		}},

		{"Done_after_commit", func(t *testing.T, c *ScheduleActivityCommand, clock clock.Clock) {
			c.Commit()

			c.Done()
			require.Equal(t, CommandState_Done, c.State())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := clock.NewMock()
			cmd := NewScheduleActivityCommand(1, "activity", []payload.Payload{}, 0, &metadata.WorkflowMetadata{}, core.QueueDefault, 0, 0, 0)

			tt.f(t, cmd, clock)
		})
	}
}

func TestScheduleActivityCommand_PropagatesTimeouts(t *testing.T) {
	clock := clock.NewMock()

	cmd := NewScheduleActivityCommand(
		1, "activity", []payload.Payload{}, 0, &metadata.WorkflowMetadata{}, core.QueueDefault,
		5*time.Minute, 30*time.Minute, 2*time.Minute,
	)

	res := cmd.Execute(clock)
	require.Len(t, res.Events, 1)

	attrs := res.Events[0].Attributes.(*history.ActivityScheduledAttributes)
	require.Equal(t, 5*time.Minute, attrs.StartToCloseTimeout)
	require.Equal(t, 30*time.Minute, attrs.ScheduleToCloseTimeout)
	require.Equal(t, 2*time.Minute, attrs.ScheduleToStartTimeout)
}
