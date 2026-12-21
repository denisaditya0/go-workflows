package client

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/metricstest"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

func signalWorkflow(ctx workflow.Context, in string) (string, error) {
	return in, nil
}

// signalWithStartBackend satisfies engine.Backend through the generated mock and
// adds the optional atomic capability.
type signalWithStartBackend struct {
	*mockbackend.MockBackend

	rec     *metricstest.Recorder
	target  *core.WorkflowInstance
	created bool
	start   *history.Event
	signal  *history.Event
}

func (b *signalWithStartBackend) SignalWithStart(
	_ context.Context,
	inst *core.WorkflowInstance,
	start, signal *history.Event,
) (*core.WorkflowInstance, bool, error) {
	b.start = start
	b.signal = signal
	if b.target != nil {
		return b.target, b.created, nil
	}
	return inst, b.created, nil
}

func newSignalWithStartBackend(t *testing.T) *signalWithStartBackend {
	t.Helper()

	rec := metricstest.New()

	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions(
		engine.WithConverter(converter.DefaultConverter),
		engine.WithLogger(slog.Default()),
		engine.WithMetrics(rec),
	))
	mb.On("Metrics").Return(rec)

	return &signalWithStartBackend{MockBackend: mb, rec: rec}
}

func TestSignalWithStart_UsesAtomicCapability(t *testing.T) {
	ctx := context.Background()

	target := core.NewWorkflowInstance("instance", "new-execution")
	b := newSignalWithStartBackend(t)
	b.target = target
	b.created = true

	rec := b.rec
	c := New(b)

	got, err := c.SignalWithStart(ctx, WorkflowInstanceOptions{InstanceID: "instance"}, signalWorkflow, []any{"input"}, "sig", "value")
	require.NoError(t, err)
	require.Same(t, target, got)

	startAttrs := b.start.Attributes.(*history.ExecutionStartedAttributes)
	require.Equal(t, workflow.QueueDefault, startAttrs.Queue)
	require.Contains(t, startAttrs.Name, "signalWorkflow")
	require.Len(t, startAttrs.Inputs, 1)
	require.JSONEq(t, `"input"`, string(startAttrs.Inputs[0]))

	sigAttrs := b.signal.Attributes.(*history.SignalReceivedAttributes)
	require.Equal(t, "sig", sigAttrs.Name)
	require.JSONEq(t, `"value"`, string(sigAttrs.Arg))

	require.Equal(t, 1, rec.Count(metrickeys.KindCounter, metrickeys.WorkflowInstanceCreated))
}

func TestSignalWithStart_SignaledActiveExecutionDoesNotCountAsCreated(t *testing.T) {
	ctx := context.Background()

	target := core.NewWorkflowInstance("instance", "active-execution")
	b := newSignalWithStartBackend(t)
	b.target = target
	b.created = false

	rec := b.rec
	c := New(b)

	got, err := c.SignalWithStart(ctx, WorkflowInstanceOptions{InstanceID: "instance"}, signalWorkflow, []any{"input"}, "sig", nil)
	require.NoError(t, err)
	require.Same(t, target, got)
	require.Zero(t, rec.Count(metrickeys.KindCounter, metrickeys.WorkflowInstanceCreated))
}

func TestSignalWithStart_UnsupportedBackend(t *testing.T) {
	ctx := context.Background()

	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))
	mb.On("Metrics").Return(metricstest.New())

	_, err := New(mb).SignalWithStart(ctx, WorkflowInstanceOptions{InstanceID: "instance"}, signalWorkflow, []any{"input"}, "sig", nil)
	require.ErrorIs(t, err, ErrSignalWithStartNotSupported)
}

type signalWithStartRecorder struct {
	middleware.MiddlewareBase

	params *middleware.SignalWithStartParams
	calls  int
}

func (r *signalWithStartRecorder) SignalWithStart(ctx context.Context, params *middleware.SignalWithStartParams, next func(context.Context) error) error {
	r.calls++
	r.params = params
	return next(ctx)
}

func TestSignalWithStart_OptionalMiddlewareHook(t *testing.T) {
	ctx := context.Background()

	target := core.NewWorkflowInstance("instance", "new-execution")
	b := newSignalWithStartBackend(t)
	b.target = target
	b.created = true

	rec := &signalWithStartRecorder{}
	c := New(b, WithMiddleware(rec))

	got, err := c.SignalWithStart(ctx, WorkflowInstanceOptions{InstanceID: "instance"}, signalWorkflow, []any{"input"}, "sig", "value")
	require.NoError(t, err)
	require.Same(t, target, got)

	require.Equal(t, 1, rec.calls)
	require.NotNil(t, rec.params)
	require.Equal(t, "sig", rec.params.SignalName)
	require.True(t, rec.params.Created)
	require.Same(t, target, rec.params.Target)
	require.JSONEq(t, `"value"`, string(rec.params.SignalPayload))
	require.Equal(t, core.QueueDefault, rec.params.Queue)
}

func TestSignalWithStart_WithInputsValidatesSignal(t *testing.T) {
	ctx := context.Background()

	b := newSignalWithStartBackend(t)
	c := New(b)

	_, err := c.SignalWithStartWithInputs(ctx, WorkflowInstanceOptions{InstanceID: "instance"}, "wf", []payload.Payload{payload.Payload(`"in"`)}, strings.Repeat("s", core.MaxSignalNameLength+1), nil)
	require.ErrorIs(t, err, core.ErrSignalNameTooLong)
}
