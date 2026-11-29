package client_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/middleware"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func newTestBackend() *backend.MockBackend {
	b := &backend.MockBackend{}
	b.On("Options").Return(&backend.DefaultOptions)
	b.On("Metrics").Return(backend.DefaultOptions.Metrics)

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
