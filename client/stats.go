package client

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine"
)

// GetStats returns backend stats.
func (c *Client) GetStats(ctx context.Context) (*engine.Stats, error) {
	return c.backend.GetStats(ctx)
}
