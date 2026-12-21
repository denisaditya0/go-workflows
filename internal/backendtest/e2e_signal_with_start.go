package test

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

var e2eSignalWithStartTests = []backendTest{
	{
		name: "SignalWithStart/StartsAndSignals",
		f: func(t *testing.T, ctx context.Context, c *client.Client, w *worker.Worker, b TestBackend) {
			wf := func(ctx workflow.Context) (string, error) {
				v, _ := workflow.NewSignalChannel[string](ctx, "start").Receive(ctx)
				return v, nil
			}
			register(t, ctx, w, []interface{}{wf}, nil)

			instance, err := c.SignalWithStart(ctx, client.WorkflowInstanceOptions{
				InstanceID: "sws-" + uuid.New().String(),
			}, wf, nil, "start", "hello")
			require.NoError(t, err)
			require.NotNil(t, instance)

			result, err := client.GetWorkflowResult[string](ctx, c, instance, 10*time.Second)
			require.NoError(t, err)
			require.Equal(t, "hello", result)
		},
	},
	{
		name: "SignalWithStart/SignalsActiveExecution",
		f: func(t *testing.T, ctx context.Context, c *client.Client, w *worker.Worker, b TestBackend) {
			wf := func(ctx workflow.Context) (string, error) {
				v, _ := workflow.NewSignalChannel[string](ctx, "start").Receive(ctx)
				return v, nil
			}
			register(t, ctx, w, []interface{}{wf}, nil)

			instanceID := "sws-" + uuid.New().String()
			first, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{InstanceID: instanceID}, wf)
			require.NoError(t, err)

			target, err := c.SignalWithStart(ctx, client.WorkflowInstanceOptions{InstanceID: instanceID}, wf, nil, "start", "hello")
			require.NoError(t, err)
			require.Equal(t, first.ExecutionID, target.ExecutionID,
				"an active execution must be signaled, not restarted")

			result, err := client.GetWorkflowResult[string](ctx, c, target, 10*time.Second)
			require.NoError(t, err)
			require.Equal(t, "hello", result)
		},
	},
	{
		name: "SignalWithStart/FinishedStartsNewExecution",
		f: func(t *testing.T, ctx context.Context, c *client.Client, w *worker.Worker, b TestBackend) {
			firstWf := func(ctx workflow.Context) (string, error) {
				return "first", nil
			}
			register(t, ctx, w, []interface{}{firstWf}, nil)

			instanceID := "sws-" + uuid.New().String()
			first, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{InstanceID: instanceID}, firstWf)
			require.NoError(t, err)

			firstResult, err := client.GetWorkflowResult[string](ctx, c, first, 10*time.Second)
			require.NoError(t, err)
			require.Equal(t, "first", firstResult)

			secondWf := func(ctx workflow.Context) (string, error) {
				v, _ := workflow.NewSignalChannel[string](ctx, "start").Receive(ctx)
				return v, nil
			}
			register(t, ctx, w, []interface{}{secondWf}, nil)

			target, err := c.SignalWithStart(ctx, client.WorkflowInstanceOptions{InstanceID: instanceID}, secondWf, nil, "start", "second")
			require.NoError(t, err)
			require.NotEqual(t, first.ExecutionID, target.ExecutionID,
				"a finished instance must start a new execution")

			result, err := client.GetWorkflowResult[string](ctx, c, target, 10*time.Second)
			require.NoError(t, err)
			require.Equal(t, "second", result)
		},
	},
}
