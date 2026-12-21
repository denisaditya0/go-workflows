package workerengine

import (
	"context"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// claimingBackend is a MockBackend that also implements the optional claim path.
type claimingBackend struct {
	*mockbackend.MockBackend

	workflowClaim engine.TaskClaim[engine.WorkflowTask]
	activityClaim engine.TaskClaim[engine.ActivityTask]
}

func (b *claimingBackend) ClaimWorkflowTasks(
	context.Context, []centralQueue, int,
) (engine.TaskClaim[engine.WorkflowTask], error) {
	return b.workflowClaim, nil
}

func (b *claimingBackend) ClaimActivityTasks(
	context.Context, []centralQueue, int,
) (engine.TaskClaim[engine.ActivityTask], error) {
	return b.activityClaim, nil
}

// centralQueue keeps the signatures readable; workflow.Queue is an alias of it.
type centralQueue = core.Queue

func TestWorkflowTaskWorker_ClaimCarriesNextDue(t *testing.T) {
	due := time.Now().Add(time.Minute)
	b := &claimingBackend{
		MockBackend:   &mockbackend.MockBackend{},
		workflowClaim: engine.TaskClaim[engine.WorkflowTask]{Tasks: []*engine.WorkflowTask{{ID: "task"}}, NextDue: due},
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
		MockBackend:   &mockbackend.MockBackend{},
		activityClaim: engine.TaskClaim[engine.ActivityTask]{Tasks: []*engine.ActivityTask{{ID: "task"}}, NextDue: due},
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
	task := &engine.WorkflowTask{ID: "task"}
	mb := &mockbackend.MockBackend{}
	mb.On("GetWorkflowTask", mock.Anything, []centralQueue{core.QueueDefault}).Return(task, nil)

	worker := &WorkflowTaskWorker{backend: mb}

	tasks, nextDue, err := worker.claim(context.Background(), []centralQueue{core.QueueDefault}, 1)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.True(t, nextDue.IsZero(), "a backend without a hint leaves the rescan budget in charge")
	mb.AssertExpectations(t)
}
