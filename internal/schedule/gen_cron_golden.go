//go:build ignore

// gen_cron_golden generates internal/schedule/testdata/cron_next_golden.json from two
// reference implementations: robfig/cron (DST cases) and adhocore/gronx (non-DST
// cases). It is excluded from the build (//go:build ignore) so the parser's tests
// do not depend on either module. Regeneration requires those modules to be
// resolvable; they are not runtime deps:
//
//	go get github.com/robfig/cron/v3 github.com/adhocore/gronx
//	go run internal/schedule/gen_cron_golden.go
//	go mod tidy   # removes them again
package main

import (
	"encoding/json"
	"os"
	"time"

	"github.com/adhocore/gronx"
	robfig "github.com/robfig/cron/v3"
)

type goldenCase struct {
	Expr  string   `json:"expr"`
	Zone  string   `json:"zone"`
	Start string   `json:"start"`
	Want  []string `json:"want"`
}

func mustLoc(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

func main() {
	utc := time.UTC
	ny := mustLoc("America/New_York")
	berlin := mustLoc("Europe/Berlin")
	lordHowe := mustLoc("Australia/Lord_Howe")
	jakarta := mustLoc("Asia/Jakarta")

	robfigExprs := []string{
		"* * * * *",
		"*/5 * * * *",
		"0/5 * * * *",
		"5/15 * * * *",
		"0-30/10 * * * *",
		"15,45 * * * *",
		"0 9 * * mon-fri",
		"0 0 1 jan *",
		"0 0 13 * fri",
		"30 2 * * *",
		"0 0 * * 0",
		"0 0 ? * mon",
		"0 0 29 2 *",
		"*/15 * * * * *",
		"10/20 * * * * *",
		"30 * * * * *",
		"@yearly",
		"@monthly",
		"@weekly",
		"@daily",
		"@midnight",
		"@hourly",
		"@every 5m",
		"@every 90s",
	}
	robfigStarts := []time.Time{
		time.Date(2024, 1, 1, 0, 0, 0, 0, utc),
		time.Date(2024, 1, 6, 10, 0, 0, 0, utc),
		time.Date(2024, 2, 28, 23, 59, 59, 0, utc),
		time.Date(2024, 2, 29, 12, 0, 0, 0, utc),
		time.Date(2024, 12, 31, 23, 59, 0, 0, utc),
		time.Date(2024, 3, 10, 1, 30, 0, 0, ny),      // US DST spring forward
		time.Date(2024, 11, 3, 0, 30, 0, 0, ny),      // US DST fall back
		time.Date(2024, 3, 31, 1, 30, 0, 0, berlin),  // EU DST spring forward
		time.Date(2024, 10, 27, 1, 30, 0, 0, berlin), // EU DST fall back
		time.Date(2024, 10, 6, 1, 45, 0, 0, lordHowe),
		time.Date(2024, 4, 7, 1, 45, 0, 0, lordHowe),
	}

	gronxExprs := []string{
		"* * * * *",
		"*/5 * * * *",
		"0/5 * * * *",
		"5/15 * * * *",
		"0-30/10 * * * *",
		"15,45 * * * *",
		"0 9 * * mon-fri",
		"0 0 1 jan *",
		"0 0 13 * fri",
		"30 2 * * *",
		"0 0 * * 0",
		"0 0 ? * mon",
		"0 0 29 2 *",
		"*/15 * * * * *",
		"10/20 * * * * *",
		"30 * * * * *",
		"@yearly",
		"@monthly",
		"@weekly",
		"@daily",
		"@hourly",
	}
	gronxStarts := []time.Time{
		time.Date(2024, 1, 1, 0, 0, 0, 0, utc),
		time.Date(2024, 1, 6, 10, 0, 0, 0, utc),
		time.Date(2024, 2, 28, 23, 59, 59, 0, utc),
		time.Date(2024, 2, 29, 12, 0, 0, 0, utc),
		time.Date(2024, 12, 31, 23, 59, 0, 0, utc),
		time.Date(2024, 3, 1, 0, 0, 0, 0, jakarta),
		time.Date(2024, 10, 1, 12, 30, 0, 0, jakarta),
	}

	out := make([]goldenCase, 0, 400)
	seen := map[string]bool{}

	add := func(expr string, start time.Time, next func(time.Time) time.Time, occurrences int) {
		key := expr + "|" + start.UTC().Format(time.RFC3339Nano)
		if seen[key] {
			return
		}
		seen[key] = true

		want := make([]string, 0, occurrences)
		t := start
		for i := 0; i < occurrences; i++ {
			t = next(t)
			if t.IsZero() {
				break
			}
			want = append(want, t.Format(time.RFC3339Nano))
		}

		out = append(out, goldenCase{
			Expr:  expr,
			Zone:  start.Location().String(),
			Start: start.Format(time.RFC3339Nano),
			Want:  want,
		})
	}

	parser := robfig.NewParser(
		robfig.SecondOptional | robfig.Minute | robfig.Hour |
			robfig.Dom | robfig.Month | robfig.Dow | robfig.Descriptor,
	)
	for _, expr := range robfigExprs {
		sched, err := parser.Parse(expr)
		if err != nil {
			panic(err)
		}
		for _, start := range robfigStarts {
			add(expr, start, sched.Next, 6)
		}
	}

	for _, expr := range gronxExprs {
		if !gronx.IsValid(expr) {
			panic("gronx rejected " + expr)
		}
		next := func(t time.Time) time.Time {
			n, err := gronx.NextTickAfter(expr, t, false)
			if err != nil {
				panic(err)
			}
			return n
		}
		for _, start := range gronxStarts {
			add(expr, start, next, 6)
		}
	}

	// One expression that can never fire, to lock in the zero-time path.
	impossible, err := parser.Parse("0 0 31 2 *")
	if err != nil {
		panic(err)
	}
	add("0 0 31 2 *", time.Date(2024, 1, 1, 0, 0, 0, 0, utc), impossible.Next, 3)

	if err := os.MkdirAll("internal/schedule/testdata", 0o755); err != nil {
		panic(err)
	}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		panic(err)
	}
	data = append(data, '\n')
	if err := os.WriteFile("internal/schedule/testdata/cron_next_golden.json", data, 0o644); err != nil {
		panic(err)
	}
}
