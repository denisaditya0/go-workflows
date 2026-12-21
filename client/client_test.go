package client

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"uuid"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_Client_CreateWorkflowInstance_ParamMismatch(t *testing.T) {
	wf := func(workflow.Context, int) (int, error) {
		return 0, nil
	}

	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	result, err := c.CreateWorkflowInstance(ctx, WorkflowInstanceOptions{
		InstanceID: "id",
	}, wf, "foo")
	require.Zero(t, result)
	require.EqualError(t, err, "mismatched argument type: expected int, got string")
	b.AssertExpectations(t)
}

func Test_Client_CreateWorkflowInstance_NameGiven(t *testing.T) {
	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))
	b.On("Metrics").Return(metrics.NewNoopMetricsClient())
	b.On("CreateWorkflowInstance", mock.Anything, mock.Anything, mock.MatchedBy(func(event *history.Event) bool {
		if event.Type != history.EventType_WorkflowExecutionStarted {
			return false
		}

		a := event.Attributes.(*history.ExecutionStartedAttributes)

		return a.Name == "workflowName"
	})).Return(nil, nil)

	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	result, err := c.CreateWorkflowInstance(ctx, WorkflowInstanceOptions{
		InstanceID: "id",
	}, "workflowName", "foo")
	require.NoError(t, err)
	require.NotZero(t, result)
	b.AssertExpectations(t)
}

func Test_Client_CreateWorkflowInstance_WorkflowNameTooLong(t *testing.T) {
	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	name := strings.Repeat("a", core.MaxWorkflowNameLength+1)
	_, err := c.CreateWorkflowInstanceWithInputs(ctx, WorkflowInstanceOptions{InstanceID: "id"}, name, nil)
	require.ErrorIs(t, err, core.ErrWorkflowNameTooLong)
	b.AssertExpectations(t)
}

func Test_Client_CreateWorkflowInstanceWithInputs_PayloadTooLarge(t *testing.T) {
	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithMaxPayloadSize(4)))
	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	_, err := c.CreateWorkflowInstanceWithInputs(ctx, WorkflowInstanceOptions{InstanceID: "id"}, "wf",
		[]payload.Payload{payload.Payload("12345")})
	require.ErrorIs(t, err, converter.ErrPayloadTooLarge)
	b.AssertExpectations(t)
}

func Test_Client_GetWorkflowResultTimeout(t *testing.T) {
	instance := core.NewWorkflowInstance(uuid.New().String(), "test")

	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	b.On("GetWorkflowInstanceState", mock.Anything, instance).Return(core.WorkflowInstanceStateActive, nil)

	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	result, err := GetWorkflowResult[int](ctx, c, instance, time.Microsecond*1)
	require.Zero(t, result)
	require.EqualError(t, err, "workflow did not finish in time: workflow did not finish in specified timeout")
	b.AssertExpectations(t)
}

func Test_Client_GetWorkflowResultSuccess(t *testing.T) {
	instance := core.NewWorkflowInstance(uuid.New().String(), "test")

	ctx := context.Background()

	mockClock := clock.NewMock()

	r, _ := converter.DefaultConverter.To(42)

	b := &mockbackend.MockBackend{}
	b.On("GetWorkflowInstanceState", mock.Anything, instance).Return(core.WorkflowInstanceStateActive, nil).Once().Run(func(args mock.Arguments) {
		// After the first call, advance the clock to immediately go to the second call below
		mockClock.Add(time.Second)
	})
	b.On("GetWorkflowInstanceState", mock.Anything, instance).Return(core.WorkflowInstanceStateFinished, nil)
	b.On("GetWorkflowInstanceHistory", mock.Anything, instance, (*int64)(nil)).Return([]*history.Event{
		history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{}),
		history.NewHistoryEvent(2, time.Now(), history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{
			Result: r,
			Error:  nil,
		}),
	}, nil)
	b.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))

	c := &Client{
		backend: b,
		clock:   mockClock,
	}

	result, err := GetWorkflowResult[int](ctx, c, instance, 0)
	require.Equal(t, 42, result)
	require.NoError(t, err)
	b.AssertExpectations(t)
}

func Test_Client_SignalWorkflow(t *testing.T) {
	instanceID := uuid.New().String()

	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))
	b.On("SignalWorkflow", mock.Anything, instanceID, mock.MatchedBy(func(event *history.Event) bool {
		return event.Type == history.EventType_SignalReceived &&
			event.Attributes.(*history.SignalReceivedAttributes).Name == "test"
	})).Return(nil)

	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	err := c.SignalWorkflow(ctx, instanceID, "test", "signal")

	require.NoError(t, err)
	b.AssertExpectations(t)
}

func Test_Client_SignalWorkflow_RejectsOverlongName(t *testing.T) {
	ctx := context.Background()

	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))

	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	err := c.SignalWorkflow(ctx, "instance", strings.Repeat("a", core.MaxSignalNameLength+1), nil)
	require.ErrorIs(t, err, core.ErrSignalNameTooLong)
	b.AssertNotCalled(t, "SignalWorkflow", mock.Anything, mock.Anything, mock.Anything)
}

func Test_Client_SignalWorkflow_WithArgs(t *testing.T) {
	instanceID := uuid.New().String()

	ctx := context.Background()

	arg := 42

	input, _ := converter.DefaultConverter.To(arg)

	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions(engine.WithConverter(converter.DefaultConverter), engine.WithLogger(slog.Default())))
	b.On("SignalWorkflow", mock.Anything, instanceID, mock.MatchedBy(func(event *history.Event) bool {
		return event.Type == history.EventType_SignalReceived &&
			event.Attributes.(*history.SignalReceivedAttributes).Name == "test" &&
			bytes.Equal(event.Attributes.(*history.SignalReceivedAttributes).Arg, input)
	})).Return(nil)

	c := &Client{
		backend: b,
		clock:   clock.New(),
	}

	err := c.SignalWorkflow(ctx, instanceID, "test", arg)

	require.NoError(t, err)
	b.AssertExpectations(t)
}
