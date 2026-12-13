package contextvalue

import (
	"github.com/denisaditya0/go-workflows/internal/sync"
	"github.com/denisaditya0/go-workflows/registry"
)

type registryKey struct{}

func WithRegistry(ctx sync.Context, r *registry.Registry) sync.Context {
	return sync.WithValue(ctx, registryKey{}, r)
}
