package converter

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"github.com/denisaditya0/go-workflows/v2/backend/payload"
)

type jsonConverter struct{}

var _ Converter = (*jsonConverter)(nil)

func (jc *jsonConverter) To(v interface{}) (payload.Payload, error) {
	return json.Marshal(v)
}

func (jc *jsonConverter) From(data payload.Payload, vptr interface{}) error {
	// Use a Decoder with UseNumber so that JSON numbers decoded into an interface{}
	// target are kept as json.Number (a string) instead of being coerced to float64,
	// which would lose precision for int64 values larger than 2^53. Decoding into a
	// concrete numeric type (e.g. int64) is unaffected and remains lossless.
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(vptr); err != nil {
		return err
	}
	// Reject payloads with trailing data: a payload is exactly one JSON value.
	// Without this check, `{"a":1}{"b":2}` silently decodes only the first value.
	// A second Decode returns io.EOF only when nothing but whitespace remains;
	// any other result (another value, trailing garbage) is a rejection.
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("converter: trailing data after JSON value")
	}
	return nil
}
