package worker

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

func newControlTestBackend() *mockbackend.MockBackend {
	opts := engine.ApplyOptions()
	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(opts)
	mb.On("Metrics").Return(opts.Metrics)
	return mb
}

func TestWorker_DynamicAdmissionControls(t *testing.T) {
	workerOpts := DefaultOptions
	workerOpts.Scheduler = nil
	workerOpts.WorkflowQueues = []workflow.Queue{"email"}
	w := New(newControlTestBackend(), &workerOpts)

	// Queue pause/resume.
	require.NoError(t, w.PauseQueue("email"))
	require.True(t, w.IsQueuePaused("email"))
	require.NoError(t, w.PauseQueue("email")) // idempotent
	require.NoError(t, w.ResumeQueue("email"))
	require.False(t, w.IsQueuePaused("email"))

	// Queue validation.
	require.Error(t, w.PauseQueue(""))
	require.Error(t, w.ResumeQueue("bad queue"))
	require.Error(t, w.SetActivityRateLimit("x", QueueRateLimit{PerSecond: 1}))

	// A syntactically valid queue this worker does not poll is rejected, so the
	// pause/rate-limit maps cannot grow on arbitrary names.
	err := w.PauseQueue("notserved")
	require.ErrorContains(t, err, "unknown queue")
	require.ErrorContains(t, w.SetActivityRateLimit("notserved", QueueRateLimit{PerSecond: 1}), "unknown queue")

	// Runtime rate-limit changes.
	_, ok := w.ActivityRateLimit("email")
	require.False(t, ok)

	require.NoError(t, w.SetActivityRateLimit("email", QueueRateLimit{PerSecond: 2.5, Burst: 4}))
	rl, ok := w.ActivityRateLimit("email")
	require.True(t, ok)
	require.Equal(t, QueueRateLimit{PerSecond: 2.5, Burst: 4}, rl)

	require.NoError(t, w.SetActivityRateLimit("email", QueueRateLimit{PerSecond: 10, Burst: 2}))
	rl, ok = w.ActivityRateLimit("email")
	require.True(t, ok)
	require.Equal(t, QueueRateLimit{PerSecond: 10, Burst: 2}, rl)

	require.NoError(t, w.ClearActivityRateLimit("email"))
	_, ok = w.ActivityRateLimit("email")
	require.False(t, ok)
}

func TestNewWorkflowWorker_HasNoActivityRateLimitControl(t *testing.T) {
	workerOpts := DefaultOptions.WorkflowWorkerOptions
	w := NewWorkflowWorker(newControlTestBackend(), &workerOpts)

	require.Error(t, w.SetActivityRateLimit("email", QueueRateLimit{PerSecond: 1}))
	_, ok := w.ActivityRateLimit("email")
	require.False(t, ok)
}

type poolReportingBackend struct {
	*mockbackend.MockBackend
	maxConns int
}

func (b *poolReportingBackend) MaxOpenConnections() int {
	return b.maxConns
}

type budgetWorker struct {
	slots   int
	pollers int
}

func (budgetWorker) Start(context.Context) error { return nil }
func (budgetWorker) WaitForCompletion() error    { return nil }
func (w budgetWorker) ConcurrencyBudget() (int, int) {
	return w.slots, w.pollers
}

func TestWorker_WarnsWhenConcurrencyExceedsPoolBudget(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions(engine.WithLogger(logger)))
	mb.On("Metrics").Return(engine.DefaultOptions.Metrics)

	w := &Worker{
		backend: &poolReportingBackend{MockBackend: mb, maxConns: 20},
		workers: []worker{budgetWorker{slots: 100, pollers: 4}},
	}
	w.warnIfOverPoolBudget()
	require.Contains(t, buf.String(), "exceeds database connection pool")

	buf.Reset()
	w.backend = &poolReportingBackend{MockBackend: mb, maxConns: 200}
	w.warnIfOverPoolBudget()
	require.NotContains(t, buf.String(), "exceeds database connection pool")
}

func TestWorkflowOrchestrator_QueueControls(t *testing.T) {
	opts := DefaultOptions
	opts.Scheduler = nil
	opts.WorkflowQueues = []workflow.Queue{"email"}
	opts.ActivityQueues = []workflow.Queue{"email"}

	o := NewWorkflowOrchestrator(newControlTestBackend(), &opts)

	require.NoError(t, o.PauseQueue("email"))
	require.True(t, o.IsQueuePaused("email"))
	require.NoError(t, o.ResumeQueue("email"))
	require.False(t, o.IsQueuePaused("email"))
	require.ErrorContains(t, o.PauseQueue("notserved"), "unknown queue")
}

func TestWorker_WarnsWhenConcurrencyIsUnlimited(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions(engine.WithLogger(logger)))
	mb.On("Metrics").Return(engine.DefaultOptions.Metrics)

	w := &Worker{
		backend: &poolReportingBackend{MockBackend: mb, maxConns: 20},
		workers: []worker{budgetWorker{slots: 0, pollers: 2}},
	}
	w.warnIfOverPoolBudget()
	require.Contains(t, buf.String(), "concurrency is unlimited")
}
