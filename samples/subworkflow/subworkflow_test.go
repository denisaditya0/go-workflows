package main

import (
	"context"
	"testing"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/tester"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_Workflow(t *testing.T) {
	tester := tester.NewWorkflowTester[any](ParentWorkflow)

	tester.Registry().RegisterWorkflow(SubWorkflow)

	tester.OnActivity(Activity1, mock.Anything, mock.Anything, mock.Anything).Return(47, nil)
	tester.OnActivity(Activity2, mock.Anything, mock.Anything, mock.Anything).Return(12, nil)

	tester.Execute(context.Background(), "Hello world"+uuid.New().String())

	require.True(t, tester.WorkflowFinished())

	wr, werr := tester.WorkflowResult()
	require.Empty(t, wr)
	require.NoError(t, werr)
	tester.AssertExpectations(t)
}
