package workerengine

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/stretchr/testify/require"
)

// failingBackend is a MockBackend that also implements
// engine.WorkflowTaskFailureRecorder so the quarantine wiring can be exercised
// without a real database.
type failingBackend struct {
	*mockbackend.MockBackend
	quarantine bool
	calls      int
}

func (f *failingBackend) RecordWorkflowTaskFailure(context.Context, *engine.WorkflowTask) (bool, error) {
	f.calls++
	return f.quarantine, nil
}

func newFailingBackend(maxAttempts int, quarantine bool) *failingBackend {
	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions(engine.WithMaxWorkflowTaskAttempts(maxAttempts)))
	return &failingBackend{MockBackend: mb, quarantine: quarantine}
}

func Test_WorkflowTaskWorker_RecordTaskFailure(t *testing.T) {
	task := &engine.WorkflowTask{WorkflowInstance: core.NewWorkflowInstance("instance", "execution")}

	t.Run("disabled when max attempts is zero", func(t *testing.T) {
		b := newFailingBackend(0, true)
		w := &WorkflowTaskWorker{backend: b, logger: slog.Default()}

		quarantined, err := w.recordTaskFailure(context.Background(), task)

		require.NoError(t, err)
		require.False(t, quarantined)
		require.Zero(t, b.calls)
	})

	t.Run("records but keeps retrying under threshold", func(t *testing.T) {
		b := newFailingBackend(3, false)
		w := &WorkflowTaskWorker{backend: b, logger: slog.Default()}

		quarantined, err := w.recordTaskFailure(context.Background(), task)

		require.NoError(t, err)
		require.False(t, quarantined)
		require.Equal(t, 1, b.calls)
	})

	t.Run("quarantines at threshold", func(t *testing.T) {
		b := newFailingBackend(3, true)
		w := &WorkflowTaskWorker{backend: b, logger: slog.Default()}

		quarantined, err := w.recordTaskFailure(context.Background(), task)

		require.NoError(t, err)
		require.True(t, quarantined)
		require.Equal(t, 1, b.calls)
	})
}

func Test_TerminalFailureEvent(t *testing.T) {
	task := &engine.WorkflowTask{WorkflowInstance: core.NewWorkflowInstance("instance", "execution")}
	task.LastSequenceID = 7

	ev := terminalFailureEvent(task, errors.New("boom"))

	require.Equal(t, history.EventType_WorkflowExecutionFinished, ev.Type)
	require.Equal(t, int64(8), ev.SequenceID)

	attrs, ok := ev.Attributes.(*history.ExecutionCompletedAttributes)
	require.True(t, ok)
	require.NotNil(t, attrs.Error)
	require.Contains(t, attrs.Error.Error(), "boom")
}

func Test_WorkflowTaskWorker_ExecuteQuarantinedShortCircuits(t *testing.T) {
	mb := &mockbackend.MockBackend{}
	mb.On("Metrics").Return(engine.DefaultOptions.Metrics)
	w := &WorkflowTaskWorker{backend: mb, logger: slog.Default()}

	task := &engine.WorkflowTask{
		WorkflowInstance: core.NewWorkflowInstance("instance", "execution"),
		Quarantined:      true,
	}

	res, err := w.Execute(context.Background(), task)

	require.NoError(t, err)
	require.Equal(t, core.WorkflowInstanceStateFinished, res.State)
	require.Len(t, res.Executed, 1)
	attrs, ok := res.Executed[0].Attributes.(*history.ExecutionCompletedAttributes)
	require.True(t, ok)
	require.NotNil(t, attrs.Error)
}
