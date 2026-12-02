package client

import (
	"context"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/workflow"
)

// ListWorkflowInstances returns workflow instances matching filter, newest first,
// resuming after the (afterInstanceID, afterExecutionID) cursor. count bounds the page.
//
// It requires a backend that implements diag.Backend (the PostgreSQL backend does).
func (c *Client) ListWorkflowInstances(ctx context.Context, filter diag.InstanceFilter, afterInstanceID, afterExecutionID string, count int) ([]*diag.WorkflowInstanceRef, error) {
	lister, ok := c.backend.(diag.Backend)
	if !ok {
		return nil, backend.ErrNotSupported{Message: "listing workflow instances"}
	}

	return lister.GetWorkflowInstancesFiltered(ctx, filter, afterInstanceID, afterExecutionID, count)
}

// GetWorkflowInstance returns the listing/detail reference for a single instance.
//
// It requires a backend that implements diag.Backend (the PostgreSQL backend does).
func (c *Client) GetWorkflowInstance(ctx context.Context, instance *workflow.Instance) (*diag.WorkflowInstanceRef, error) {
	lister, ok := c.backend.(diag.Backend)
	if !ok {
		return nil, backend.ErrNotSupported{Message: "reading workflow instances"}
	}

	return lister.GetWorkflowInstance(ctx, instance)
}
