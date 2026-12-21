package history

import "github.com/denisaditya0/go-workflows/v2/backend/payload"

type SubWorkflowCompletedAttributes struct {
	Result payload.Payload `json:"result,omitempty"`
}
