package client

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

const (
	defaultListCount = 50
	maxListCount     = 200
)

func clampListCount(count int) int {
	if count <= 0 {
		return defaultListCount
	}
	if count > maxListCount {
		return maxListCount
	}
	return count
}

// ListWorkflowInstances returns workflow instances matching filter, newest first,
// resuming after the (afterInstanceID, afterExecutionID) cursor. count bounds the page.
//
// It requires a backend that implements backend.Visibility (the PostgreSQL backend does).
func (c *Client) ListWorkflowInstances(ctx context.Context, filter backend.InstanceFilter, afterInstanceID, afterExecutionID string, count int) ([]*backend.InstanceRef, error) {
	lister, ok := c.backend.(backend.Visibility)
	if !ok {
		return nil, backend.ErrNotSupported{Message: "listing workflow instances"}
	}

	return lister.GetWorkflowInstancesFiltered(ctx, filter, afterInstanceID, afterExecutionID, clampListCount(count))
}

// GetWorkflowInstance returns the listing/detail reference for a single instance.
//
// It requires a backend that implements backend.Visibility (the PostgreSQL backend does).
func (c *Client) GetWorkflowInstance(ctx context.Context, instance *workflow.Instance) (*backend.InstanceRef, error) {
	lister, ok := c.backend.(backend.Visibility)
	if !ok {
		return nil, backend.ErrNotSupported{Message: "reading workflow instances"}
	}

	return lister.GetWorkflowInstance(ctx, instance)
}
