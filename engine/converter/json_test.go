package converter

import (
	"encoding/json"
	"testing"
)

// Test_JSON_RoundTrip_LargeInt64_Typed verifies that a large int64 (> 2^53)
// round-trips losslessly when decoded into a typed int64 target. This is the safe
// path (json.Unmarshal into an int target does not go through float64).
func Test_JSON_RoundTrip_LargeInt64_Typed(t *testing.T) {
	c := &jsonConverter{}

	const want int64 = 9_007_199_254_740_993 // 2^53 + 1, not representable as float64

	p, err := c.To(want)
	if err != nil {
		t.Fatal(err)
	}

	var got int64
	if err := c.From(p, &got); err != nil {
		t.Fatal(err)
	}

	if got != want {
		t.Fatalf("typed round-trip lost precision: want %d, got %d", want, got)
	}
}

// Test_JSON_From_RejectsTrailingData verifies that a payload containing more
// than one JSON value (or garbage after the first value) is rejected instead of
// silently decoding only the first value.
func Test_JSON_From_RejectsTrailingData(t *testing.T) {
	c := &jsonConverter{}

	cases := []string{
		`{"a":1}{"b":2}`,  // second value
		`{"a":1} garbage`, // trailing garbage
		`[1,2]]`,          // extra closing token
		`{"a":1} null`,    // trailing null value
	}
	for _, in := range cases {
		var v any
		if err := c.From([]byte(in), &v); err == nil {
			t.Errorf("From(%q): expected error for trailing data, got nil", in)
		}
	}

	// A single value with trailing whitespace must still decode.
	var v map[string]any
	if err := c.From([]byte("{\"a\":1}\n"), &v); err != nil {
		t.Errorf("From with trailing newline: unexpected error: %v", err)
	}
	if v["a"] == nil {
		t.Error("From with trailing newline did not decode the value")
	}
}

// Test_JSON_RoundTrip_LargeInt64_Any verifies that decoding a large int64 (> 2^53)
// into an interface{} target preserves precision. The converter uses
// json.Decoder.UseNumber, so numbers decode into json.Number (not float64), keeping
// full int64 precision. This is the fix for cschleiden/go-workflows#471.
func Test_JSON_RoundTrip_LargeInt64_Any(t *testing.T) {
	c := &jsonConverter{}

	const want int64 = 9_007_199_254_740_993 // 2^53 + 1

	p, err := c.To(want)
	if err != nil {
		t.Fatal(err)
	}

	var got any
	if err := c.From(p, &got); err != nil {
		t.Fatal(err)
	}

	num, ok := got.(json.Number)
	if !ok {
		t.Fatalf("expected json.Number from any decode (UseNumber), got %T = %v", got, got)
	}

	gotInt, err := num.Int64()
	if err != nil {
		t.Fatalf("json.Number.Int64() failed: %v", err)
	}
	if gotInt != want {
		t.Fatalf("any round-trip lost precision: want %d, got %d", want, gotInt)
	}
}
