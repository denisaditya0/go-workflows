package tester

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/backend/postgres"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/internal/pgenv"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"uuid"
)

// The conformance script is intentionally plain: two activities in sequence,
// passing the first result to the second. It is the smallest workflow that
// exercises command scheduling, activity completion and result propagation.

func ConformanceAdd(_ context.Context, a, b int) (int, error) {
	return a + b, nil
}

func ConformanceDouble(_ context.Context, a int) (int, error) {
	return a * 2, nil
}

func ConformanceWorkflow(ctx workflow.Context, a, b int) (int, error) {
	sum, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ConformanceAdd, a, b).Get(ctx)
	if err != nil {
		return 0, err
	}

	return workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, ConformanceDouble, sum).Get(ctx)
}

// TestTesterMatchesWorkerHistory is the replay-conformance check: the same
// workflow script must produce the same semantic history through the tester and
// through a real worker on Postgres. Task-cycle events are filtered out; the
// compared projection is the workflow's own decisions (activities scheduled and
// completed) plus the terminal events.
func TestTesterMatchesWorkerHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("conformance test requires PostgreSQL")
	}

	b := newConformanceBackend(t)
	ctx, cancel := context.WithCancel(context.Background())

	opts := worker.DefaultOptions
	opts.DrainTimeout = 10 * time.Second
	opts.MaxParallelWorkflowTasks = 8
	opts.MaxParallelActivityTasks = 8

	w := worker.New(b, &opts)
	require.NoError(t, w.RegisterWorkflow(ConformanceWorkflow))
	require.NoError(t, w.RegisterActivity(ConformanceAdd))
	require.NoError(t, w.RegisterActivity(ConformanceDouble))
	require.NoError(t, w.Start(ctx))
	defer func() {
		cancel()
		_ = w.WaitForCompletion()
	}()

	c := client.New(b)
	instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.New().String(),
	}, ConformanceWorkflow, 1, 2)
	require.NoError(t, err)

	got, err := client.GetWorkflowResult[int](ctx, c, instance, 15*time.Second)
	require.NoError(t, err)
	require.Equal(t, 6, got)

	events, err := b.GetWorkflowInstanceHistory(ctx, instance, nil)
	require.NoError(t, err)
	workerHistory := projectHistory(events)

	tt := NewWorkflowTester[int](ConformanceWorkflow)
	tt.OnActivity(ConformanceAdd, mock.Anything, 1, 2).Return(3, nil)
	tt.OnActivity(ConformanceDouble, mock.Anything, 3).Return(6, nil)
	tt.Execute(context.Background(), 1, 2)

	require.True(t, tt.WorkflowFinished(), "tester workflow did not finish")
	testerResult, err := tt.WorkflowResult()
	require.NoError(t, err)
	require.Equal(t, 6, testerResult)
	tt.AssertExpectations(t)

	require.Equal(t, workerHistory, projectHistory(mainWorkflowHistory(tt)),
		"the tester and the worker must record the same workflow decisions")
}

// mainWorkflowHistory returns the executed history of the workflow under test.
// The tester records per-workflow history on its testWorkflow (the top-level
// field is unused), so look it up by instance ID.
func mainWorkflowHistory(tt *workflowTester[int]) []*history.Event {
	for _, twf := range tt.testWorkflows {
		if twf.instance != nil && twf.instance.InstanceID == tt.wfi.InstanceID {
			return twf.history
		}
	}

	return nil
}

// projectHistory keeps the workflow's own decisions: execution boundaries and
// activity scheduling/completion. Task-start/heartbeat noise is ignored, as are
// timestamps, instance IDs and sequence IDs (the tester and the worker assign
// those independently).
func projectHistory(events []*history.Event) []string {
	out := make([]string, 0, len(events))

	for _, e := range events {
		if e == nil {
			continue
		}

		label := e.Type.String()
		switch e.Type {
		case history.EventType_WorkflowExecutionStarted,
			history.EventType_WorkflowExecutionFinished,
			history.EventType_WorkflowExecutionCanceled,
			history.EventType_WorkflowExecutionTerminated:
		case history.EventType_ActivityScheduled:
			if a, ok := e.Attributes.(*history.ActivityScheduledAttributes); ok {
				label += ":" + a.Name
			}
		case history.EventType_ActivityCompleted, history.EventType_ActivityFailed:
		default:
			continue
		}

		out = append(out, label)
	}

	return out
}

func newConformanceBackend(t *testing.T) backend.Backend {
	t.Helper()

	cfg := pgenv.Load()
	if cfg.Password == "" {
		cfg.User = "root"
		cfg.Password = "root"
	}

	admin, err := sql.Open("pgx", fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=postgres sslmode=disable",
		cfg.Host, cfg.Port, cfg.User, cfg.Password,
	))
	if err != nil {
		t.Skipf("connecting to postgres: %v", err)
	}

	if err := admin.Ping(); err != nil {
		_ = admin.Close()
		t.Skipf("PostgreSQL not available: %v", err)
	}

	dbName := "conf_test_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := admin.Exec("CREATE DATABASE " + dbName); err != nil {
		_ = admin.Close()
		t.Fatalf("creating database: %v", err)
	}

	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)"); err != nil {
			t.Logf("dropping database: %v", err)
		}
		_ = admin.Close()
	})

	b := postgres.NewPostgresBackend(cfg.Host, cfg.Port, cfg.User, cfg.Password, dbName)
	t.Cleanup(func() {
		_ = b.Close()
	})

	return b
}
