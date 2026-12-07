package converter

import (
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/backend/payload"
)

// ErrPayloadTooLarge is returned when a serialized payload exceeds the configured
// maximum size. Use errors.Is to detect it.
var ErrPayloadTooLarge = errors.New("payload exceeds maximum size")

// sizeLimitedConverter wraps a Converter and rejects payloads larger than max on
// To. From is passed through unchanged: the bytes are already materialized by the
// time they are decoded, and enforcing the limit on read would reject rows written
// before the limit was configured.
type sizeLimitedConverter struct {
	inner Converter
	max   int64
}

// WithMaxSize returns a Converter that rejects any payload larger than max bytes.
// A nil converter or a non-positive max returns the converter unchanged.
func WithMaxSize(c Converter, max int64) Converter {
	if c == nil || max <= 0 {
		return c
	}
	return &sizeLimitedConverter{inner: c, max: max}
}

func (s *sizeLimitedConverter) To(v interface{}) (payload.Payload, error) {
	p, err := s.inner.To(v)
	if err != nil {
		return nil, err
	}
	if int64(len(p)) > s.max {
		return nil, fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(p), s.max)
	}
	return p, nil
}

func (s *sizeLimitedConverter) From(data payload.Payload, v interface{}) error {
	return s.inner.From(data, v)
}
