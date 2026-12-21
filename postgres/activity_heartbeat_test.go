package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// Test_PostgresBackend_ActivityHeartbeat verifies migration 000016 and the
// RecordActivityHeartbeat round-trip: details are persisted, the lease is
// renewed, and a lost lease is reported.
func Test_PostgresBackend_ActivityHeartbeat(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	require.NoError(t, err)
	defer adminDB.Close()

	dbName := "test_hb_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	_, err = adminDB.Exec("CREATE DATABASE " + dbName)
	require.NoError(t, err)
	defer func() { _, _ = adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)") }()

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	ctx := context.Background()

	_, err = b.db.ExecContext(ctx,
		`INSERT INTO activities (activity_id, instance_id, execution_id, event_type, queue, timestamp, schedule_event_id, visible_at, worker)
		 VALUES ($1, $2, $3, 0, '', NOW(), 0, NULL, $4)`,
		"activity-1", "instance-1", "execution-1", b.workerName)
	require.NoError(t, err)

	task := &engine.ActivityTask{
		ActivityID:       "activity-1",
		WorkflowInstance: core.NewWorkflowInstance("instance-1", "execution-1"),
	}

	// A heartbeat from the owning worker persists details and renews the lease.
	require.NoError(t, b.RecordActivityHeartbeat(ctx, task, []byte(`{"done":7}`)))

	var (
		details                  []byte
		heartbeatAt, lockedUntil time.Time
	)
	require.NoError(t, b.db.QueryRowContext(ctx,
		`SELECT heartbeat_details, heartbeat_at, locked_until FROM activities WHERE activity_id = $1`,
		"activity-1").Scan(&details, &heartbeatAt, &lockedUntil))
	require.JSONEq(t, `{"done":7}`, string(details))
	require.False(t, heartbeatAt.IsZero(), "heartbeat_at should be set")
	require.True(t, lockedUntil.After(time.Now()), "lease should be renewed")

	// Once another worker owns the activity, the heartbeat reports a lost lease.
	_, err = b.db.ExecContext(ctx, `UPDATE activities SET worker = 'other-worker' WHERE activity_id = $1`, "activity-1")
	require.NoError(t, err)

	err = b.RecordActivityHeartbeat(ctx, task, []byte(`{"done":8}`))
	require.ErrorIs(t, err, engine.ErrActivityLeaseLost)
}

// Test_PostgresBackend_ActivityHeartbeat_ClearedOnClaim verifies that claiming an
// activity (single and batch paths) clears heartbeat state left behind by a
// previous owner, so heartbeat_at always describes the current worker.
func Test_PostgresBackend_ActivityHeartbeat_ClearedOnClaim(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	require.NoError(t, err)
	defer adminDB.Close()

	dbName := "test_hbc_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	_, err = adminDB.Exec("CREATE DATABASE " + dbName)
	require.NoError(t, err)
	defer func() { _, _ = adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)") }()

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	ctx := context.Background()

	attributes, err := history.SerializeAttributes(&history.ActivityScheduledAttributes{Name: "act"})
	require.NoError(t, err)

	seed := func(activityID string) {
		_, err := b.db.ExecContext(ctx,
			`INSERT INTO activities
				(activity_id, instance_id, execution_id, event_type, queue, timestamp, schedule_event_id,
				 visible_at, locked_until, worker, heartbeat_at, heartbeat_details)
			 VALUES ($1, 'instance-1', 'execution-1', $2, '', NOW(), 0, NULL, NULL, 'dead-worker', NOW(), '{"stale":true}')`,
			activityID, int(history.EventType_ActivityScheduled))
		require.NoError(t, err)

		_, err = b.db.ExecContext(ctx,
			`INSERT INTO attributes (event_id, instance_id, execution_id, data) VALUES ($1, 'instance-1', 'execution-1', $2)`,
			activityID, attributes)
		require.NoError(t, err)
	}

	assertHeartbeatCleared := func(activityID string) {
		var (
			heartbeatAt sql.NullTime
			rawDetails  []byte
		)

		require.NoError(t, b.db.QueryRowContext(ctx,
			`SELECT heartbeat_at, heartbeat_details FROM activities WHERE activity_id = $1`, activityID,
		).Scan(&heartbeatAt, &rawDetails))
		require.False(t, heartbeatAt.Valid, "heartbeat_at should be cleared on claim")
		require.Nil(t, rawDetails, "heartbeat_details should be cleared on claim")
	}

	t.Run("single claim", func(t *testing.T) {
		seed("act-single")

		task, err := b.GetActivityTask(ctx, []workflow.Queue{""})
		require.NoError(t, err)
		require.NotNil(t, task)
		require.Equal(t, "act-single", task.ActivityID)

		assertHeartbeatCleared("act-single")
	})

	t.Run("batch claim", func(t *testing.T) {
		// Clear the queue first so the batch claim picks up only this row.
		_, err := b.db.ExecContext(ctx, `DELETE FROM activities`)
		require.NoError(t, err)

		seed("act-batch")

		tasks, err := b.GetActivityTasks(ctx, []workflow.Queue{""}, 5)
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.Equal(t, "act-batch", tasks[0].ActivityID)

		assertHeartbeatCleared("act-batch")
	})
}
