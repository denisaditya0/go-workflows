package client

import (
	"context"
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/stretchr/testify/require"
)

func Test_Client_ListUnsupported(t *testing.T) {
	c := New(&mockbackend.MockBackend{})

	_, err := c.ListWorkflowInstances(context.Background(), engine.InstanceFilter{}, "", "", 10)

	var notSupported engine.ErrNotSupported
	require.ErrorAs(t, err, &notSupported)
}
