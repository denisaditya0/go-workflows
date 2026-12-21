package contextvalue

import (
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
	"github.com/denisaditya0/go-workflows/v2/registry"
)

type registryKey struct{}

func WithRegistry(ctx sync.Context, r *registry.Registry) sync.Context {
	return sync.WithValue(ctx, registryKey{}, r)
}
