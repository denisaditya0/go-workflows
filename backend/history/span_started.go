package history

import "github.com/denisaditya0/go-workflows/v2/backend/payload"

type TraceStartedAttributes struct {
	SpanID payload.Payload `json:"spanID"`
}
