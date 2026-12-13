package history

import (
	"time"

	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
)

type ActivityScheduledAttributes struct {
	Name string `json:"name,omitempty"`

	Attempt int `json:"attempt,omitempty"`

	Inputs []payload.Payload `json:"inputs,omitempty"`

	Metadata *metadata.WorkflowMetadata `json:"metadata,omitempty"`

	Queue core.Queue `json:"queue,omitempty"`

	// StartToCloseTimeout bounds a single attempt's execution. Zero disables it.
	StartToCloseTimeout time.Duration `json:"start_to_close_timeout,omitempty"`

	// ScheduleToCloseTimeout bounds the whole activity including retries. Zero
	// disables it. It is enforced workflow-side so it stays deterministic.
	ScheduleToCloseTimeout time.Duration `json:"schedule_to_close_timeout,omitempty"`

	// ScheduleToStartTimeout bounds how long the activity may wait in the queue
	// before a worker starts it. Zero disables it. Enforced by the activity
	// executor against the task's ScheduledAt time.
	ScheduleToStartTimeout time.Duration `json:"schedule_to_start_timeout,omitempty"`
}
