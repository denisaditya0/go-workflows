package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"uuid"
)

func newNotifyBackend(t *testing.T, extra ...backend.BackendOption) *postgresBackend {
	t.Helper()

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adminDB.Close() })

	dbName := "test_notify_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)") })

	opts := append([]backend.BackendOption{backend.WithTaskNotifications()}, extra...)

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName,
		WithBackendOptions(opts...))
	t.Cleanup(func() { b.Close() })

	return b
}

// Test_PostgresBackend_TaskReadyNotifies verifies the opt-in LISTEN/NOTIFY wakeup:
// inserting work fires the trigger and the backend's TaskReady channel receives.
func Test_PostgresBackend_TaskReadyNotifies(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newNotifyBackend(t)

	notifier, ok := any(b).(backend.TaskNotifier)
	if !ok {
		t.Fatal("postgres backend does not implement backend.TaskNotifier")
	}

	ctx := context.Background()

	// The listener may not have connected yet when the first insert happens, so
	// retry with fresh work until a notification is observed.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		instance := core.NewWorkflowInstance("notify-"+uuid.New().String(), uuid.New().String())
		if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
		)); err != nil {
			t.Fatalf("creating instance: %v", err)
		}

		select {
		case <-notifier.TaskReady():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}

	t.Fatal("no task-ready notification received")
}

// recordingMetrics captures gauge/counter values so tests can assert on them.
type recordingMetrics struct {
	mu       sync.Mutex
	gauges   map[string]int64
	counters map[string]int64
}

func newRecordingMetrics() *recordingMetrics {
	return &recordingMetrics{gauges: map[string]int64{}, counters: map[string]int64{}}
}

func (r *recordingMetrics) Counter(name string, _ metrics.Tags, value int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] += value
}

func (r *recordingMetrics) Distribution(string, metrics.Tags, float64) {}

func (r *recordingMetrics) Gauge(name string, _ metrics.Tags, value int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = value
}

func (r *recordingMetrics) Timing(string, metrics.Tags, time.Duration) {}

func (r *recordingMetrics) WithTags(metrics.Tags) metrics.Client { return r }

func (r *recordingMetrics) gauge(name string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gauges[name]
}

// Test_PostgresBackend_NotifyListenerMetrics verifies the listener reports a
// connected gauge once LISTEN is established, so operators can spot missed-wakeup
// windows via reconnects.
func Test_PostgresBackend_NotifyListenerMetrics(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	rm := newRecordingMetrics()
	newNotifyBackend(t, backend.WithMetrics(rm))

	require.Eventually(t, func() bool {
		return rm.gauge(metrickeys.NotifyListenerConnected) == 1
	}, 10*time.Second, 50*time.Millisecond, "listener should report connected")
}

// Test_PostgresBackend_TaskNotificationsEnabled verifies the capability probe
// used by worker constructors does not register a subscriber.
func Test_PostgresBackend_TaskNotificationsEnabled(t *testing.T) {
	pb := &postgresBackend{options: &options{Options: &backend.Options{TaskNotifications: true}}}

	require.True(t, pb.TaskNotificationsEnabled())
	require.Empty(t, pb.readySubs, "probing must not register a subscriber")

	pb.options.TaskNotifications = false
	require.False(t, pb.TaskNotificationsEnabled())
}
