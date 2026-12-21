package history

import "github.com/denisaditya0/go-workflows/v2/engine/payload"

type TraceStartedAttributes struct {
	SpanID payload.Payload `json:"spanID"`
}
