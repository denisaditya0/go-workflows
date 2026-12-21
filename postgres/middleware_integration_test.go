package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

func mwIntegrationAdd(_ context.Context, n int) (int, error) { return n + 1, nil }

func mwIntegrationWorkflow(ctx workflow.Context) (int, error) {
	return workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, mwIntegrationAdd, 41).Get(ctx)
}

// recordingMiddleware records the operations it wraps. It implements the whole
// Middleware interface through MiddlewareBase and only overrides the methods the
// test exercises.
type recordingMiddleware struct {
	middleware.MiddlewareBase

	mu    sync.Mutex
	calls map[string]int
}

func (m *recordingMiddleware) record(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[name]++
}

func (m *recordingMiddleware) count(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[name]
}

func (m *recordingMiddleware) CreateWorkflowInstance(ctx context.Context, _ *middleware.CreateWorkflowInstanceParams, next func(context.Context) error) error {
	m.record("create")
	return next(ctx)
}

func (m *recordingMiddleware) ExecuteWorkflowTask(ctx context.Context, _ *middleware.WorkflowTaskParams, next func(context.Context) error) error {
	m.record("workflow_task")
	return next(ctx)
}

func (m *recordingMiddleware) ExecuteActivity(ctx context.Context, _ *middleware.ActivityTaskParams, next func(context.Context) error) error {
	m.record("activity")
	return next(ctx)
}

// Test_MiddlewareAndHooks_Integration runs a real workflow through a Postgres
// backend to verify that client and worker middleware wrap the expected
// operations and that hooks observe committed workflow events exactly once.
func Test_MiddlewareAndHooks_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	require.NoError(t, err)
	defer adminDB.Close()

	dbName := "test_middleware_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	_, err = adminDB.Exec("CREATE DATABASE " + dbName)
	require.NoError(t, err)
	defer adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)")

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName)
	defer b.db.Close()

	mw := &recordingMiddleware{calls: map[string]int{}}

	var (
		hooksMu     sync.Mutex
		hooksEvents []*middleware.Event
	)
	hooks := middleware.Hooks{middleware.HookFunc(func(_ context.Context, ev *middleware.Event) {
		hooksMu.Lock()
		defer hooksMu.Unlock()
		hooksEvents = append(hooksEvents, ev)
	})}

	options := worker.DefaultOptions
	options.Middlewares = middleware.Middlewares{mw}
	options.Hooks = hooks

	w := worker.New(b, &options)
	require.NoError(t, w.RegisterWorkflow(mwIntegrationWorkflow))
	require.NoError(t, w.RegisterActivity(mwIntegrationAdd))
	require.NoError(t, w.Start(ctx))

	c := client.New(b, client.WithMiddleware(mw))

	instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: "mw-" + uuid.New().String(),
	}, mwIntegrationWorkflow)
	require.NoError(t, err)

	result, err := client.GetWorkflowResult[int](ctx, c, instance, 20*time.Second)
	require.NoError(t, err)
	require.Equal(t, 42, result)

	// Stop the worker and wait for in-flight tasks (and their hooks) to finish.
	cancel()
	require.NoError(t, w.WaitForCompletion())

	require.GreaterOrEqual(t, mw.count("create"), 1, "client middleware should wrap create")
	require.GreaterOrEqual(t, mw.count("workflow_task"), 1, "workflow middleware should wrap task execution")
	require.GreaterOrEqual(t, mw.count("activity"), 1, "activity middleware should wrap activity execution")

	hooksMu.Lock()
	defer hooksMu.Unlock()

	require.NotEmpty(t, hooksEvents, "hooks should observe committed events")

	seen := map[history.EventType]int{}
	for _, ev := range hooksEvents {
		require.NotNil(t, ev.Instance)
		require.NotNil(t, ev.History)
		require.Equal(t, instance.InstanceID, ev.Instance.InstanceID)
		require.Equal(t, "mwIntegrationWorkflow", ev.WorkflowName)
		seen[ev.History.Type]++
	}

	require.Equal(t, 1, seen[history.EventType_WorkflowExecutionStarted], "started event must be observed exactly once")
	require.Equal(t, 1, seen[history.EventType_WorkflowExecutionFinished], "finished event must be observed exactly once")
	require.Equal(t, 1, seen[history.EventType_ActivityScheduled], "scheduled activity must be observed exactly once")
	require.Equal(t, 1, seen[history.EventType_ActivityCompleted], "completed activity must be observed exactly once")
	// WorkflowTaskStarted is emitted for every task; there is at least one.
	require.GreaterOrEqual(t, seen[history.EventType_WorkflowTaskStarted], 1)
}
