package command

import (
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
)

type ScheduleActivityCommand struct {
	command

	Name     string
	Inputs   []payload.Payload
	Attempt  int
	Metadata *metadata.WorkflowMetadata
	Queue    core.Queue

	StartToCloseTimeout    time.Duration
	ScheduleToCloseTimeout time.Duration
	ScheduleToStartTimeout time.Duration
}

var _ Command = (*ScheduleActivityCommand)(nil)

func NewScheduleActivityCommand(
	id int64,
	name string,
	inputs []payload.Payload,
	attempt int,
	metadata *metadata.WorkflowMetadata,
	queue core.Queue,
	startToCloseTimeout, scheduleToCloseTimeout, scheduleToStartTimeout time.Duration,
) *ScheduleActivityCommand {
	return &ScheduleActivityCommand{
		command: command{
			id:    id,
			name:  "ScheduleActivity",
			state: CommandState_Pending,
		},
		Name:                   name,
		Attempt:                attempt,
		Inputs:                 inputs,
		Metadata:               metadata,
		Queue:                  queue,
		StartToCloseTimeout:    startToCloseTimeout,
		ScheduleToCloseTimeout: scheduleToCloseTimeout,
		ScheduleToStartTimeout: scheduleToStartTimeout,
	}
}

// Abandon marks the activity command as done without emitting a scheduled event.
// It is used when a workflow-side schedule-to-close timer fires before the
// attempt was committed (or while it was in flight), so the command must neither
// be scheduled nor transition through the normal Done() path.
func (c *ScheduleActivityCommand) Abandon() {
	switch c.state {
	case CommandState_Pending, CommandState_Committed:
		c.state = CommandState_Done
	}
}

func (c *ScheduleActivityCommand) Execute(clock clock.Clock) *CommandResult {
	switch c.state {
	case CommandState_Pending:
		c.state = CommandState_Committed

		event := history.NewPendingEvent(
			clock.Now(),
			history.EventType_ActivityScheduled,
			&history.ActivityScheduledAttributes{
				Name:                   c.Name,
				Inputs:                 c.Inputs,
				Attempt:                c.Attempt,
				Metadata:               c.Metadata,
				Queue:                  c.Queue,
				StartToCloseTimeout:    c.StartToCloseTimeout,
				ScheduleToCloseTimeout: c.ScheduleToCloseTimeout,
				ScheduleToStartTimeout: c.ScheduleToStartTimeout,
			},
			history.ScheduleEventID(c.id))

		return &CommandResult{
			Events:         []*history.Event{event},
			ActivityEvents: []*history.Event{event},
		}
	}

	return nil
}
