package schedulerengine

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/postgres"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/internal/pgenv"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	_ "github.com/jackc/pgx/v5/stdlib"
	"uuid"
)

// recordingMiddleware counts client create calls so the test can verify the
// scheduler's internal client is wrapped with the configured middleware.
type recordingMiddleware struct {
	middleware.MiddlewareBase
	creates atomic.Int32
}

func (m *recordingMiddleware) CreateWorkflowInstance(ctx context.Context, _ *middleware.CreateWorkflowInstanceParams, next func(context.Context) error) error {
	m.creates.Add(1)
	return next(ctx)
}

// TestSchedulerPostgres runs the scheduler against a real PostgreSQL database and
// verifies that a due schedule creates a workflow instance. It is skipped in
// -short mode and requires the docker-compose Postgres service.
func TestSchedulerPostgres(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test requires PostgreSQL")
	}

	// Resolve from POSTGRES_* env vars or the repository .env file, falling
	// back to root/root for setups without a .env (CI service, portable pg).
	cfg := pgenv.Load()
	if cfg.Password == "" {
		cfg.User = "root"
		cfg.Password = "root"
	}
	host, port, user, password := cfg.Host, cfg.Port, cfg.User, cfg.Password

	admin, err := sql.Open("pgx", fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=postgres sslmode=disable", host, port, user, password))
	if err != nil {
		t.Fatalf("connecting to postgres: %v", err)
	}
	defer admin.Close()

	if err := admin.Ping(); err != nil {
		t.Skipf("PostgreSQL not available: %v", err)
	}

	dbName := "sched_test_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := admin.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatalf("creating database: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)"); err != nil {
			t.Logf("dropping database: %v", err)
		}
	})

	b := postgres.NewPostgresBackend(host, port, user, password, dbName)
	t.Cleanup(func() {
		_ = b.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mw := &recordingMiddleware{}
	c := client.New(b, client.WithMiddleware(mw))
	starter := func(ctx context.Context, req StartRequest) (string, string, error) {
		wfi, err := c.CreateWorkflowInstanceWithInputs(ctx, client.WorkflowInstanceOptions{
			InstanceID: req.InstanceID,
			Queue:      req.Queue,
		}, req.WorkflowName, req.Inputs)
		if err != nil {
			return "", "", err
		}
		return wfi.InstanceID, wfi.ExecutionID, nil
	}

	s, err := New(b, starter, &Options{
		PollInterval:  50 * time.Millisecond,
		LeaseDuration: 5 * time.Second,
		BatchSize:     10,
	})
	if err != nil {
		t.Fatal(err)
	}

	schedules := client.New(b).Schedules()

	startAt := time.Now().Add(-time.Second).UTC().Truncate(time.Second)
	_, err = schedules.Create(ctx, client.ScheduleSpec{
		ID:       "nightly",
		Workflow: "NightlyWorkflow",
		Interval: time.Hour,
		StartAt:  &startAt,
		Args:     []any{"hello"},
	})
	if err != nil {
		t.Fatalf("creating schedule: %v", err)
	}

	if err := s.Start(ctx); err != nil {
		t.Fatalf("starting scheduler: %v", err)
	}

	var instanceID, executionID string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		schedule, err := schedules.Get(ctx, "nightly")
		if err != nil {
			t.Fatalf("getting schedule: %v", err)
		}
		if schedule.LastInstanceID != "" {
			instanceID = schedule.LastInstanceID
			executionID = schedule.LastExecutionID
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if instanceID == "" {
		t.Fatal("scheduler did not fire within timeout")
	}

	want := scheduledInstanceID("nightly", startAt)
	if instanceID != want {
		t.Fatalf("instance ID = %q, want %q", instanceID, want)
	}

	state, err := b.GetWorkflowInstanceState(ctx, &core.WorkflowInstance{InstanceID: instanceID, ExecutionID: executionID})
	if err != nil {
		t.Fatalf("getting instance state: %v", err)
	}
	if state != core.WorkflowInstanceStateActive {
		t.Fatalf("instance state = %v, want active", state)
	}

	if got := mw.creates.Load(); got != 1 {
		t.Fatalf("middleware observed %d creates, want 1", got)
	}

	s.Stop()
	if err := s.WaitForCompletion(); err != nil {
		t.Fatalf("stopping scheduler: %v", err)
	}
}
