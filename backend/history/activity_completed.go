package history

import "github.com/denisaditya0/go-workflows/v2/backend/payload"

type ActivityCompletedAttributes struct {
	Result payload.Payload `json:"result,omitempty"`
}
