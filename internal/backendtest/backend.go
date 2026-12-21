package test

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

type TestBackend interface {
	engine.Backend

	GetFutureEvents(ctx context.Context) ([]*history.Event, error)
}
