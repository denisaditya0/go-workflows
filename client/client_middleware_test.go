package client_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func newTestBackend() *mockbackend.MockBackend {
	b := &mockbackend.MockBackend{}
	b.On("Options").Return(&engine.DefaultOptions)
	b.On("Metrics").Return(engine.DefaultOptions.Metrics)

	return b
}

type recordingMiddleware struct {
	middleware.MiddlewareBase

	events *[]string
}

func (m *recordingMiddleware) CreateWorkflowInstance(ctx context.Context, _ *middleware.CreateWorkflowInstanceParams, next func(context.Context) error) error {
	*m.events = append(*m.events, "create:before")
	err := next(ctx)
	*m.events = append(*m.events, "create:after")
	return err
}

func (m *recordingMiddleware) CancelWorkflowInstance(ctx context.Context, _ *core.WorkflowInstance, next func(context.Context) error) error {
	*m.events = append(*m.events, "cancel:before")
	err := next(ctx)
	*m.events = append(*m.events, "cancel:after")
	return err
}

func (m *recordingMiddleware) SignalWorkflow(ctx context.Context, _ *middleware.SignalWorkflowParams, next func(context.Context) error) error {
	*m.events = append(*m.events, "signal:before")
	err := next(ctx)
	*m.events = append(*m.events, "signal:after")
	return err
}

func (m *recordingMiddleware) TerminateWorkflowInstance(ctx context.Context, _ *middleware.TerminateWorkflowInstanceParams, next func(context.Context) error) error {
	*m.events = append(*m.events, "terminate:before")
	err := next(ctx)
	*m.events = append(*m.events, "terminate:after")
	return err
}

func (m *recordingMiddleware) RemoveWorkflowInstance(ctx context.Context, _ *middleware.RemoveWorkflowInstanceParams, next func(context.Context) error) error {
	*m.events = append(*m.events, "remove:before")
	err := next(ctx)
	*m.events = append(*m.events, "remove:after")
	return err
}

func (m *recordingMiddleware) RemoveWorkflowInstances(ctx context.Context, _ *middleware.RemoveWorkflowInstancesParams, next func(context.Context) error) error {
	*m.events = append(*m.events, "remove-all:before")
	err := next(ctx)
	*m.events = append(*m.events, "remove-all:after")
	return err
}

func TestClient_MiddlewareWrapsCreate(t *testing.T) {
	b := newTestBackend()
	b.On("CreateWorkflowInstance", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	_, err := c.CreateWorkflowInstanceWithInputs(context.Background(),
		client.WorkflowInstanceOptions{InstanceID: "instance"}, "workflow", nil)
	require.NoError(t, err)

	require.Equal(t, []string{"create:before", "create:after"}, events)
	b.AssertCalled(t, "CreateWorkflowInstance", mock.Anything, mock.Anything, mock.Anything)
}

func TestClient_MiddlewareWrapsCancel(t *testing.T) {
	b := newTestBackend()
	b.On("CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	instance := core.NewWorkflowInstance("instance", "execution")
	require.NoError(t, c.CancelWorkflowInstance(context.Background(), instance))

	require.Equal(t, []string{"cancel:before", "cancel:after"}, events)
	b.AssertCalled(t, "CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything)
}

func TestClient_MiddlewareWrapsSignal(t *testing.T) {
	b := newTestBackend()
	b.On("SignalWorkflow", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	require.NoError(t, c.SignalWorkflow(context.Background(), "instance", "signal", "arg"))

	require.Equal(t, []string{"signal:before", "signal:after"}, events)
	b.AssertCalled(t, "SignalWorkflow", mock.Anything, mock.Anything, mock.Anything)
}

func TestClient_MiddlewareOrder(t *testing.T) {
	b := newTestBackend()
	b.On("CreateWorkflowInstance", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(
		&recordingMiddleware{events: &events},
		&recordingMiddleware{events: &events},
	))

	_, err := c.CreateWorkflowInstanceWithInputs(context.Background(),
		client.WorkflowInstanceOptions{InstanceID: "instance"}, "workflow", nil)
	require.NoError(t, err)

	require.True(t, slices.Equal([]string{
		"create:before", "create:before", "create:after", "create:after",
	}, events), "events = %v", events)
}

var errBlocked = errors.New("blocked")

type blockingMiddleware struct {
	middleware.MiddlewareBase
}

func (blockingMiddleware) CreateWorkflowInstance(context.Context, *middleware.CreateWorkflowInstanceParams, func(context.Context) error) error {
	return errBlocked
}

func TestClient_MiddlewareShortCircuit(t *testing.T) {
	b := newTestBackend()

	c := client.New(b, client.WithMiddleware(blockingMiddleware{}))

	_, err := c.CreateWorkflowInstanceWithInputs(context.Background(),
		client.WorkflowInstanceOptions{InstanceID: "instance"}, "workflow", nil)
	require.ErrorIs(t, err, errBlocked)

	b.AssertNotCalled(t, "CreateWorkflowInstance", mock.Anything, mock.Anything, mock.Anything)
}

// terminatingBackend adds the optional termination capability to the mock.
type terminatingBackend struct {
	*mockbackend.MockBackend
}

func (b *terminatingBackend) TerminateWorkflowInstance(context.Context, *core.WorkflowInstance, *history.Event) error {
	return nil
}

func TestClient_MiddlewareWrapsTerminate(t *testing.T) {
	b := &terminatingBackend{MockBackend: newTestBackend()}

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	instance := core.NewWorkflowInstance("instance", "execution")
	require.NoError(t, c.TerminateWorkflowInstance(context.Background(), instance, "maintenance"))

	require.Equal(t, []string{"terminate:before", "terminate:after"}, events)
}

func TestClient_MiddlewareWrapsRemove(t *testing.T) {
	b := newTestBackend()
	b.On("RemoveWorkflowInstance", mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	instance := core.NewWorkflowInstance("instance", "execution")
	require.NoError(t, c.RemoveWorkflowInstance(context.Background(), instance))

	require.Equal(t, []string{"remove:before", "remove:after"}, events)
	b.AssertCalled(t, "RemoveWorkflowInstance", mock.Anything, mock.Anything)
}

func TestClient_MiddlewareWrapsRemoveAll(t *testing.T) {
	b := newTestBackend()
	b.On("RemoveWorkflowInstances", mock.Anything, mock.Anything).Return(nil)

	var events []string
	c := client.New(b, client.WithMiddleware(&recordingMiddleware{events: &events}))

	require.NoError(t, c.RemoveWorkflowInstances(context.Background(), engine.RemoveFinishedBefore(time.Now())))

	require.Equal(t, []string{"remove-all:before", "remove-all:after"}, events)
	b.AssertCalled(t, "RemoveWorkflowInstances", mock.Anything, mock.Anything)
}
