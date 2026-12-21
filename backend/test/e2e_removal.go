package test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

var e2eRemovalTests = []backendTest{
	{
		name: "RemoveWorkflowInstances/Removes",
		f: func(t *testing.T, ctx context.Context, c *client.Client, w *worker.Worker, b TestBackend) {
			wf := func(ctx workflow.Context) (bool, error) {
				return true, nil
			}

			register(t, ctx, w, []interface{}{wf}, nil)

			workflowA := runWorkflow(t, ctx, c, wf)
			_, err := client.GetWorkflowResult[bool](ctx, c, workflowA, time.Second*10)
			require.NoError(t, err)

			for i := 0; i < 10; i++ {
				time.Sleep(300 * time.Millisecond)

				err = b.RemoveWorkflowInstances(ctx, backend.RemoveFinishedBefore(time.Now()))
				if errors.As(err, &backend.ErrNotSupported{}) {
					t.Skip()
					return
				}

				require.NoError(t, err)

				_, err = c.GetWorkflowInstanceState(ctx, workflowA)
				if errors.Is(err, backend.ErrInstanceNotFound) {
					break
				}
			}

			require.ErrorIs(t, err, backend.ErrInstanceNotFound)
		},
	},
}
