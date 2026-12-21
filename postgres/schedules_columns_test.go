package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestScheduleColumns_Order freezes the column order that scanSchedule and the
// INSERT/UPDATE statements rely on. Reordering scheduleColumns without updating
// those call sites would silently map values to the wrong fields.
func TestScheduleColumns_Order(t *testing.T) {
	want := []string{
		"id", "workflow_name", "queue", "inputs", "cron_expression", "interval_ns",
		"timezone", "start_at", "end_at", "enabled", "overlap_policy", "catchup_policy",
		"next_run_at", "last_run_at", "last_instance_id", "last_execution_id",
		"num_fired", "created_at", "updated_at",
	}

	require.Equal(t, want, scheduleColumns)
	require.Equal(t, strings.Join(want, ", "), scheduleSelectColumns)

	prefixed := make([]string, len(want))
	for i, c := range want {
		prefixed[i] = "s." + c
	}
	require.Equal(t, strings.Join(prefixed, ", "), prefixedScheduleColumns("s."))
}
