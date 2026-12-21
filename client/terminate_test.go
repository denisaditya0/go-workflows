package client

import (
	"context"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/stretchr/testify/require"
)

func Test_Client_TerminateUnsupported(t *testing.T) {
	c := New(&backend.MockBackend{})

	err := c.TerminateWorkflowInstance(context.Background(), core.NewWorkflowInstance("instance", "execution"), "reason")

	var notSupported backend.ErrNotSupported
	require.ErrorAs(t, err, &notSupported)
}
