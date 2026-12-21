package history

import (
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/core"
)

type ExecutionStartedAttributes struct {
	Queue core.Queue `json:"queue,omitempty"`

	Name string `json:"name,omitempty"`

	Metadata *core.WorkflowMetadata `json:"metadata,omitempty"`

	Inputs []payload.Payload `json:"inputs,omitempty"`
}
