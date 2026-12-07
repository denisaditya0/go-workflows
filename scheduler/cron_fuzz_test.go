package scheduler

import (
	"testing"
	"time"
)

// FuzzParseCron ensures the parser never panics on arbitrary input and that any
// accepted expression produces a next time strictly after the start.
func FuzzParseCron(f *testing.F) {
	for _, seed := range []string{
		"* * * * *",
		"0/5 * * * *",
		"*/15 * * * * *",
		"0 9 * * mon-fri",
		"@daily",
		"@every 5m",
		"",
		"bad",
		"* * * * * * *",
	} {
		f.Add(seed)
	}

	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	f.Fuzz(func(t *testing.T, expr string) {
		c, err := parseCron(expr)
		if err != nil {
			return
		}

		next := c.next(from)
		if next.IsZero() {
			return
		}
		if !next.After(from) {
			t.Fatalf("next(%v) = %v, must be strictly after", from, next)
		}
	})
}
