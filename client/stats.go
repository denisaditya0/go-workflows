package client

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/backend"
)

// GetStats returns backend stats.
func (c *Client) GetStats(ctx context.Context) (*backend.Stats, error) {
	return c.backend.GetStats(ctx)
}
