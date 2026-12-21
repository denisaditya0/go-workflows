package test

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
)

type TestBackend interface {
	backend.Backend

	GetFutureEvents(ctx context.Context) ([]*history.Event, error)
}
