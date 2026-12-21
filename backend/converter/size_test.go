package converter

import (
	"errors"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend/payload"
)

func TestWithMaxSize_RejectsLargePayload(t *testing.T) {
	c := WithMaxSize(DefaultConverter, 8)

	if _, err := c.To("0123456789"); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}

	p, err := c.To("hi")
	if err != nil {
		t.Fatalf("expected small payload to pass, got %v", err)
	}
	if string(p) != `"hi"` {
		t.Fatalf("unexpected payload %q", string(p))
	}
}

func TestWithMaxSize_RejectsLargePayloadOnRead(t *testing.T) {
	c := WithMaxSize(DefaultConverter, 10)

	// The read path enforces the same limit as the write path, bounding
	// decode-time memory for rows that predate the limit.
	var got string
	err := c.From(payload.Payload(`"a much larger value than the limit"`), &got)
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge on read, got %v", err)
	}

	// A payload within the limit still decodes.
	if err := c.From(payload.Payload(`"ok"`), &got); err != nil {
		t.Fatalf("small payload should decode, got %v", err)
	}
	if got != "ok" {
		t.Fatalf("unexpected decoded value %q", got)
	}
}

func TestWithMaxSize_Disabled(t *testing.T) {
	for _, limit := range []int64{0, -1} {
		c := WithMaxSize(DefaultConverter, limit)
		if _, err := c.To("0123456789"); err != nil {
			t.Fatalf("limit=%d should disable the limit, got %v", limit, err)
		}
	}
}
