package client

import (
	"context"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/stretchr/testify/require"
)

func Test_Client_ListUnsupported(t *testing.T) {
	c := New(&backend.MockBackend{})

	_, err := c.ListWorkflowInstances(context.Background(), backend.InstanceFilter{}, "", "", 10)

	var notSupported backend.ErrNotSupported
	require.ErrorAs(t, err, &notSupported)
}
