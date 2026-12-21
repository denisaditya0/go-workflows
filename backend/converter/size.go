package converter

import (
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/backend/payload"
)

// ErrPayloadTooLarge is returned when a serialized payload exceeds the configured
// maximum size. Use errors.Is to detect it.
var ErrPayloadTooLarge = errors.New("payload exceeds maximum size")

// sizeLimitedConverter wraps a Converter and rejects payloads larger than max on
// both To (write) and From (read). Read-side enforcement bounds decode-time
// memory for rows that predate the limit or were written out-of-band; note that
// raising MaxPayloadSize does not retroactively break rows already stored under
// a higher limit, but lowering it (or upgrading to a default where stored rows
// exceed the limit) will make those rows fail to decode — see
// backend.Options.MaxPayloadSize for the upgrade guidance.
type sizeLimitedConverter struct {
	inner Converter
	max   int64
}

// WithMaxSize returns a Converter that rejects any payload larger than max bytes.
// A nil converter or a non-positive max returns the converter unchanged.
func WithMaxSize(c Converter, limit int64) Converter {
	if c == nil || limit <= 0 {
		return c
	}
	return &sizeLimitedConverter{inner: c, max: limit}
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
	if int64(len(data)) > s.max {
		return fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(data), s.max)
	}
	return s.inner.From(data, v)
}
