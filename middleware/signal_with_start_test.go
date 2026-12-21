package middleware_test

import (
	"context"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/stretchr/testify/require"
)

type signalWithStartRecorder struct {
	middleware.MiddlewareBase

	name  string
	order *[]string
}

func (r *signalWithStartRecorder) SignalWithStart(ctx context.Context, _ *middleware.SignalWithStartParams, next func(context.Context) error) error {
	*r.order = append(*r.order, r.name)
	return next(ctx)
}

func TestMiddlewares_SignalWithStartChainsImplementersOnly(t *testing.T) {
	var order []string

	plain := middleware.MiddlewareBase{}
	first := &signalWithStartRecorder{name: "first", order: &order}
	second := &signalWithStartRecorder{name: "second", order: &order}

	mws := middleware.Middlewares{plain, nil, first, plain, second}

	err := mws.SignalWithStart(context.Background(), &middleware.SignalWithStartParams{}, func(context.Context) error {
		order = append(order, "next")
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"first", "second", "next"}, order)
}

func TestMiddlewares_SignalWithStartWithoutImplementersIsPassThrough(t *testing.T) {
	called := false

	mws := middleware.Middlewares{middleware.MiddlewareBase{}, nil}
	err := mws.SignalWithStart(context.Background(), &middleware.SignalWithStartParams{}, func(context.Context) error {
		called = true
		return nil
	})

	require.NoError(t, err)
	require.True(t, called)
}
