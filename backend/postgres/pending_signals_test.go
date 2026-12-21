package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"uuid"
)

// newPendingSignalsBackend creates an isolated database with the given backend
// options, for tests that need a non-default signal/task bound.
func newPendingSignalsBackend(t *testing.T, opts ...backend.BackendOption) *postgresBackend {
	t.Helper()

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	require.NoError(t, err)
	t.Cleanup(func() { adminDB.Close() })

	dbName := "test_signals_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	_, err = adminDB.Exec("CREATE DATABASE " + dbName)
	require.NoError(t, err)
	t.Cleanup(func() { adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)") })

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName, WithBackendOptions(opts...))
	t.Cleanup(func() { b.db.Close() })

	return b
}

func newTestSignalEvent(t *testing.T, name string, arg any) *history.Event {
	t.Helper()

	encoded, err := converter.DefaultConverter.To(arg)
	require.NoError(t, err)

	return history.NewPendingEvent(time.Now(), history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{Name: name, Arg: encoded})
}

func createTestInstance(t *testing.T, b *postgresBackend) *core.WorkflowInstance {
	t.Helper()

	instance := core.NewWorkflowInstance("signals-"+uuid.New().String(), uuid.New().String())
	require.NoError(t, b.CreateWorkflowInstance(context.Background(), instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)))

	return instance
}

// Test_PostgresBackend_PendingSignalCountCap verifies an execution cannot
// accumulate more pending signals than the configured cap.
func Test_PostgresBackend_PendingSignalCountCap(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(2),
		backend.WithMaxPendingSignalBytes(0),
	)
	ctx := context.Background()
	instance := createTestInstance(t, b)

	require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s1", nil)))
	require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s2", nil)))

	err := b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s3", nil))
	require.ErrorIs(t, err, backend.ErrTooManyPendingSignals)
}

// Test_PostgresBackend_PendingSignalByteCap verifies the byte cap is enforced
// independently of the count cap.
func Test_PostgresBackend_PendingSignalByteCap(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(0),
		backend.WithMaxPendingSignalBytes(16),
	)
	ctx := context.Background()
	instance := createTestInstance(t, b)

	require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s1", strings.Repeat("a", 64))))

	err := b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s2", strings.Repeat("a", 64)))
	require.ErrorIs(t, err, backend.ErrTooManyPendingSignals)
}

// Test_PostgresBackend_ClaimCapsPendingEvents verifies one task never carries
// more pending events than MaxPendingEventsPerTask, leaving the rest for the
// next task.
func Test_PostgresBackend_ClaimCapsPendingEvents(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		backend.WithMaxPendingSignalsPerInstance(0),
		backend.WithMaxPendingSignalBytes(0),
		backend.WithMaxPendingEventsPerTask(1),
	)
	ctx := context.Background()
	instance := createTestInstance(t, b)

	require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s1", nil)))
	require.NoError(t, b.SignalWorkflow(ctx, instance.InstanceID, newTestSignalEvent(t, "s2", nil)))

	task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
	require.NoError(t, err)
	require.NotNil(t, task)
	require.Len(t, task.NewEvents, 1, "the claim must cap the events carried by one task")
}
