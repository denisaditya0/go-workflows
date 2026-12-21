package schedule

import (
	"fmt"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/stretchr/testify/require"
)

func newTestResolver() *Resolver {
	return NewResolver()
}

func TestNextRunCatchupNone(t *testing.T) {
	r := newTestResolver()
	fire := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2024, 1, 1, 0, 5, 30, 0, time.UTC)

	got, err := r.NextRun(Trigger{Cron: "* * * * *", TimeZone: "UTC"}, fire, now, backend.ScheduleCatchupNone)
	if err != nil {
		t.Fatal(err)
	}

	want := time.Date(2024, 1, 1, 0, 6, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("next = %v, want %v", got, want)
	}
}

func TestNextRunCatchupAll(t *testing.T) {
	r := newTestResolver()
	fire := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2024, 1, 1, 0, 5, 30, 0, time.UTC)

	got, err := r.NextRun(Trigger{Cron: "* * * * *", TimeZone: "UTC"}, fire, now, backend.ScheduleCatchupAll)
	if err != nil {
		t.Fatal(err)
	}

	want := time.Date(2024, 1, 1, 0, 1, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("next = %v, want %v", got, want)
	}
}

func TestNextRunInterval(t *testing.T) {
	r := newTestResolver()
	fire := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2024, 1, 1, 0, 3, 30, 0, time.UTC)

	trigger := Trigger{Interval: time.Minute}
	got, err := r.NextRun(trigger, fire, now, backend.ScheduleCatchupNone)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2024, 1, 1, 0, 4, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("none: next = %v, want %v", got, want)
	}

	got, err = r.NextRun(trigger, fire, now, backend.ScheduleCatchupAll)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2024, 1, 1, 0, 1, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("all: next = %v, want %v", got, want)
	}
}

func TestNextRunFastForwardsFarPastInterval(t *testing.T) {
	r := newTestResolver()
	fire := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	// A one-nanosecond interval means ~1.7e18 missed occurrences. Catch-up must
	// skip them arithmetically instead of stepping through each one.
	trigger := Trigger{Interval: time.Nanosecond}

	done := make(chan time.Time, 1)
	go func() {
		got, err := r.NextRun(trigger, fire, now, backend.ScheduleCatchupNone)
		if err != nil {
			t.Error(err)
		}
		done <- got
	}()

	select {
	case got := <-done:
		require.True(t, got.After(now), "next run must be after now")
		require.Equal(t, now.Add(time.Nanosecond).UTC(), got)
	case <-time.After(5 * time.Second):
		t.Fatal("NextRun did not fast-forward an interval schedule in O(1)")
	}
}

func TestNextRunFastForwardsFarPastCron(t *testing.T) {
	r := newTestResolver()
	fire := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	now := time.Date(2024, 1, 1, 0, 0, 30, 0, time.UTC)

	// A seconds-granular cron from 1970 has ~1.7e9 missed occurrences.
	trigger := Trigger{Cron: "* * * * * *", TimeZone: "UTC"}

	done := make(chan time.Time, 1)
	go func() {
		got, err := r.NextRun(trigger, fire, now, backend.ScheduleCatchupNone)
		if err != nil {
			t.Error(err)
		}
		done <- got
	}()

	select {
	case got := <-done:
		require.Equal(t, now.Add(time.Second).UTC(), got, "next run is the first occurrence after now")
	case <-time.After(5 * time.Second):
		t.Fatal("NextRun did not fast-forward a cron schedule to the next occurrence after now")
	}
}

func TestResolverCronCacheIsBounded(t *testing.T) {
	r := newTestResolver()

	for i := 0; i < maxCronCacheEntries+50; i++ {
		expr := fmt.Sprintf("%d %d * * *", i%60, i/60)
		_, err := r.cron(expr)
		require.NoError(t, err, "expression %q", expr)
	}

	require.LessOrEqual(t, len(r.crons), maxCronCacheEntries,
		"parsed cron cache must stay bounded")
}

func TestResolverLocationCacheIsBounded(t *testing.T) {
	r := newTestResolver()

	for i := 0; i < maxCronCacheEntries; i++ {
		r.locs[fmt.Sprintf("tz-%d", i)] = time.UTC
	}

	_, err := r.location("UTC")
	require.NoError(t, err)
	require.LessOrEqual(t, len(r.locs), maxCronCacheEntries,
		"timezone cache must stay bounded")
}

func TestFirstRun(t *testing.T) {
	r := newTestResolver()
	now := time.Date(2024, 1, 1, 0, 2, 30, 0, time.UTC)

	got, err := r.FirstRun(Trigger{Cron: "* * * * *", TimeZone: "UTC"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2024, 1, 1, 0, 3, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("cron first run = %v, want %v", got, want)
	}

	got, err = r.FirstRun(Trigger{Interval: 10 * time.Minute, TimeZone: "UTC"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if want := now.Add(10 * time.Minute); !got.Equal(want) {
		t.Fatalf("interval first run = %v, want %v", got, want)
	}

	startAt := time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC)
	got, err = r.FirstRun(Trigger{Cron: "0 0 * * *", TimeZone: "UTC", StartAt: &startAt}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(startAt) {
		t.Fatalf("startAt first run = %v, want %v", got, startAt)
	}
}
