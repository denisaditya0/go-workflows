package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Test_PostgresBackend_ListSchedulesPage verifies keyset pagination by ID.
func Test_PostgresBackend_ListSchedulesPage(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	for _, id := range []string{"s1", "s2", "s3"} {
		s := &backend.Schedule{
			ID:           id,
			WorkflowName: "wf",
			Queue:        workflow.QueueDefault,
			Cron:         "* * * * *",
			TimeZone:     "UTC",
			Enabled:      true,
			NextRunAt:    time.Now().Add(time.Hour),
		}
		if err := b.CreateSchedule(ctx, s); err != nil {
			t.Fatalf("creating %s: %v", id, err)
		}
	}

	ids := func(schedules []*backend.Schedule) []string {
		out := make([]string, len(schedules))
		for i, s := range schedules {
			out[i] = s.ID
		}
		return out
	}

	first, err := b.ListSchedulesPage(ctx, 2, "")
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if got := ids(first); len(got) != 2 || got[0] != "s1" || got[1] != "s2" {
		t.Fatalf("first page = %v, want [s1 s2]", got)
	}

	second, err := b.ListSchedulesPage(ctx, 2, "s2")
	if err != nil {
		t.Fatalf("second page: %v", err)
	}
	if got := ids(second); len(got) != 1 || got[0] != "s3" {
		t.Fatalf("second page = %v, want [s3]", got)
	}

	empty, err := b.ListSchedulesPage(ctx, 2, "s3")
	if err != nil {
		t.Fatalf("empty page: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("empty page = %v, want none", ids(empty))
	}

	all, err := b.ListSchedules(ctx)
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("list all = %d, want 3", len(all))
	}
}
