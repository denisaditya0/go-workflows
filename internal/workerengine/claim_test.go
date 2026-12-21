package workerengine

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// claimingBackend is a MockBackend that also implements the optional claim path.
type claimingBackend struct {
	*backend.MockBackend

	workflowClaim backend.TaskClaim[backend.WorkflowTask]
	activityClaim backend.TaskClaim[backend.ActivityTask]
}

func (b *claimingBackend) ClaimWorkflowTasks(
	context.Context, []centralQueue, int,
) (backend.TaskClaim[backend.WorkflowTask], error) {
	return b.workflowClaim, nil
}

func (b *claimingBackend) ClaimActivityTasks(
	context.Context, []centralQueue, int,
) (backend.TaskClaim[backend.ActivityTask], error) {
	return b.activityClaim, nil
}

// centralQueue keeps the signatures readable; workflow.Queue is an alias of it.
type centralQueue = core.Queue

func TestWorkflowTaskWorker_ClaimCarriesNextDue(t *testing.T) {
	due := time.Now().Add(time.Minute)
	b := &claimingBackend{
		MockBackend:   &backend.MockBackend{},
		workflowClaim: backend.TaskClaim[backend.WorkflowTask]{Tasks: []*backend.WorkflowTask{{ID: "task"}}, NextDue: due},
	}

	worker := &WorkflowTaskWorker{backend: b}

	tasks, nextDue, err := worker.claim(context.Background(), []centralQueue{core.QueueDefault}, 5)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, due, nextDue, "the claim's hint must reach the worker unchanged")
}

func TestActivityTaskWorker_ClaimCarriesNextDue(t *testing.T) {
	due := time.Now().Add(time.Minute)
	b := &claimingBackend{
		MockBackend:   &backend.MockBackend{},
		activityClaim: backend.TaskClaim[backend.ActivityTask]{Tasks: []*backend.ActivityTask{{ID: "task"}}, NextDue: due},
	}

	worker := &ActivityTaskWorker{backend: b}

	tasks, nextDue, err := worker.claim(context.Background(), []centralQueue{core.QueueDefault}, 5)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, due, nextDue)
}

// TestWorkflowTaskWorker_ClaimFallsBackWithoutHint verifies backends without the
// claim path still work, with no hint (the rescan budget then applies).
func TestWorkflowTaskWorker_ClaimFallsBackWithoutHint(t *testing.T) {
	task := &backend.WorkflowTask{ID: "task"}
	mb := &backend.MockBackend{}
	mb.On("GetWorkflowTask", mock.Anything, []centralQueue{core.QueueDefault}).Return(task, nil)

	worker := &WorkflowTaskWorker{backend: mb}

	tasks, nextDue, err := worker.claim(context.Background(), []centralQueue{core.QueueDefault}, 1)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.True(t, nextDue.IsZero(), "a backend without a hint leaves the rescan budget in charge")
	mb.AssertExpectations(t)
}
