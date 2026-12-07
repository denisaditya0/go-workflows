package scheduler

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"
)

// cronGoldenCase is one row of testdata/cron_next_golden.json. Want holds absolute
// RFC3339Nano timestamps produced by a reference implementation (robfig/cron for
// DST cases, adhocore/gronx for non-DST cases) when the vectors were generated.
// Start + Zone reconstruct the exact start instant in its IANA location.
type cronGoldenCase struct {
	Expr  string   `json:"expr"`
	Zone  string   `json:"zone"`
	Start string   `json:"start"`
	Want  []string `json:"want"`
}

func collectNext(next func(time.Time) time.Time, from time.Time, n int) []time.Time {
	out := make([]time.Time, 0, n)
	t := from
	for i := 0; i < n; i++ {
		t = next(t)
		if t.IsZero() {
			break
		}
		out = append(out, t)
	}
	return out
}

// TestCronNextGolden validates the parser and matcher against checked-in vectors
// from two independent cron implementations. It keeps the strong differential
// coverage without depending on either module at build or test time. The vectors
// were generated from robfig/cron (DST cases) and adhocore/gronx (non-DST cases)
// by scheduler/gen_cron_golden.go. To regenerate: temporarily `go get` those two
// modules, run `go run scheduler/gen_cron_golden.go`, then `go mod tidy`.
func TestCronNextGolden(t *testing.T) {
	data, err := os.ReadFile("testdata/cron_next_golden.json")
	if err != nil {
		t.Fatalf("reading golden file: %v", err)
	}

	var cases []cronGoldenCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatalf("parsing golden file: %v", err)
	}
	if len(cases) == 0 {
		t.Fatal("golden file has no cases")
	}

	for i, c := range cases {
		i, c := i, c
		t.Run(fmt.Sprintf("%03d_%s", i, c.Expr), func(t *testing.T) {
			loc := time.UTC
			if c.Zone != "" && c.Zone != "UTC" {
				var err error
				loc, err = time.LoadLocation(c.Zone)
				if err != nil {
					t.Skipf("timezone %q unavailable: %v", c.Zone, err)
				}
			}

			start, err := time.Parse(time.RFC3339Nano, c.Start)
			if err != nil {
				t.Fatalf("parsing start %q: %v", c.Start, err)
			}
			start = start.In(loc)

			schedule, err := parseCron(c.Expr)
			if err != nil {
				t.Fatalf("parseCron(%q): %v", c.Expr, err)
			}

			got := collectNext(schedule.next, start, len(c.Want))
			if len(got) != len(c.Want) {
				t.Fatalf("got %d occurrences, want %d", len(got), len(c.Want))
			}

			for j := range got {
				want, err := time.Parse(time.RFC3339Nano, c.Want[j])
				if err != nil {
					t.Fatalf("parsing want[%d] %q: %v", j, c.Want[j], err)
				}
				if !got[j].Equal(want) {
					t.Fatalf("next[%d] = %v, want %v", j, got[j], want)
				}
			}
		})
	}
}
