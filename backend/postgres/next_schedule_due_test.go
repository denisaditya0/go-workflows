package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Test_PostgresBackend_NextScheduleDue verifies the due hint ignores disabled
// schedules, reports a leased schedule's expiry, and otherwise returns the
// earliest next run.
func Test_PostgresBackend_NextScheduleDue(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)

	create := func(id string, next time.Time, enabled bool) {
		t.Helper()
		if err := b.CreateSchedule(ctx, &backend.Schedule{
			ID:           id,
			WorkflowName: "wf",
			Queue:        workflow.QueueDefault,
			Cron:         "* * * * *",
			TimeZone:     "UTC",
			Enabled:      enabled,
			NextRunAt:    next,
		}); err != nil {
			t.Fatalf("creating schedule %s: %v", id, err)
		}
	}

	due, err := b.NextScheduleDue(ctx, now)
	if err != nil {
		t.Fatalf("empty due: %v", err)
	}
	if !due.IsZero() {
		t.Fatalf("empty due = %v, want zero", due)
	}

	create("a", now.Add(time.Hour), true)
	create("b", now.Add(2*time.Hour), true)
	create("c", now.Add(30*time.Minute), false)

	due, err = b.NextScheduleDue(ctx, now)
	if err != nil {
		t.Fatalf("first due: %v", err)
	}
	if !due.Equal(now.Add(time.Hour)) {
		t.Fatalf("first due = %v, want %v (disabled c ignored)", due, now.Add(time.Hour))
	}

	// A leased schedule is not claimable until its lease expires, so the lease
	// expiry becomes the next wake-up when it is earlier than another next run.
	if _, err := b.db.ExecContext(ctx, `UPDATE schedules SET locked_until = $2 WHERE id = $1`, "a", now.Add(5*time.Minute)); err != nil {
		t.Fatalf("leasing a: %v", err)
	}

	due, err = b.NextScheduleDue(ctx, now)
	if err != nil {
		t.Fatalf("leased due: %v", err)
	}
	if !due.Equal(now.Add(5 * time.Minute)) {
		t.Fatalf("leased due = %v, want %v", due, now.Add(5*time.Minute))
	}
}
