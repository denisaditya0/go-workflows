package test

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

var e2eQueueTests = []backendTest{
	{
		name: "Queues/OnlyPullsWorkflowsFromGivenQueues",
		f: func(t *testing.T, ctx context.Context, c *client.Client, w *worker.Worker, b TestBackend) {
			wf := func(ctx workflow.Context) (bool, error) {
				return true, nil
			}

			wfNever := func(ctx workflow.Context) (bool, error) {
				panic("should never be called")
			}

			register(t, ctx, w, []interface{}{wf, wfNever}, nil)

			instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
				InstanceID: uuid.New().String(),
			}, wf)
			require.NoError(t, err)

			neverInstance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
				InstanceID: uuid.New().String(),
				Queue:      "Never",
			}, wfNever)
			require.NoError(t, err)

			ns, err := c.GetWorkflowInstanceState(ctx, neverInstance)
			require.NoError(t, err)
			require.Equal(t, core.WorkflowInstanceStateActive, ns)

			_, err = client.GetWorkflowResult[any](ctx, c, instance, time.Second*10)
			require.NoError(t, err)
		},
	},
}
