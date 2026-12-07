package converter

import (
	"errors"
	"testing"

	"github.com/denisaditya0/go-workflows/backend/payload"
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

func TestWithMaxSize_PassesThroughFrom(t *testing.T) {
	c := WithMaxSize(DefaultConverter, 1)

	var got string
	if err := c.From(payload.Payload(`"a much larger value than the limit"`), &got); err != nil {
		t.Fatalf("From should not enforce the write limit: %v", err)
	}
	if got != "a much larger value than the limit" {
		t.Fatalf("unexpected decoded value %q", got)
	}
}

func TestWithMaxSize_Disabled(t *testing.T) {
	for _, max := range []int64{0, -1} {
		c := WithMaxSize(DefaultConverter, max)
		if _, err := c.To("0123456789"); err != nil {
			t.Fatalf("max=%d should disable the limit, got %v", max, err)
		}
	}
}
