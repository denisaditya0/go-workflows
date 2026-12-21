package client

import (
	"context"
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/require"
)

func Test_Client_TerminateUnsupported(t *testing.T) {
	c := New(&mockbackend.MockBackend{})

	err := c.TerminateWorkflowInstance(context.Background(), core.NewWorkflowInstance("instance", "execution"), "reason")

	var notSupported engine.ErrNotSupported
	require.ErrorAs(t, err, &notSupported)
}
