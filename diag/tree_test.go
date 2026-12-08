package diag

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/workflow"
)

type fakeTreeBackend struct {
	*backend.MockBackend
	instances map[string]*WorkflowInstanceRef
	histories map[string][]*history.Event
}

func (f *fakeTreeBackend) GetWorkflowInstance(_ context.Context, instance *core.WorkflowInstance) (*WorkflowInstanceRef, error) {
	return f.instances[treeKey(instance)], nil
}

func (f *fakeTreeBackend) GetWorkflowInstanceHistory(_ context.Context, instance *workflow.Instance, _ *int64) ([]*history.Event, error) {
	return f.histories[treeKey(instance)], nil
}

func (f *fakeTreeBackend) GetWorkflowInstances(context.Context, string, string, int) ([]*WorkflowInstanceRef, error) {
	return nil, nil
}

func (f *fakeTreeBackend) GetWorkflowTree(context.Context, *core.WorkflowInstance) (*WorkflowInstanceTree, error) {
	return nil, nil
}

func (f *fakeTreeBackend) GetWorkflowInstancePayloads(context.Context, *core.WorkflowInstance) ([]byte, []byte, []byte, error) {
	return nil, nil, nil, nil
}

func (f *fakeTreeBackend) GetWorkflowInstancesFiltered(context.Context, InstanceFilter, string, string, int) ([]*WorkflowInstanceRef, error) {
	return nil, nil
}

func countTreeNodes(t *WorkflowInstanceTree) int {
	if t == nil {
		return 0
	}
	n := 1
	for _, c := range t.Children {
		n += countTreeNodes(c)
	}
	return n
}

func TestInstanceTreeBuilder_MaxNodes(t *testing.T) {
	const n = 6

	instances := map[string]*WorkflowInstanceRef{}
	histories := map[string][]*history.Event{}
	chain := make([]*core.WorkflowInstance, n)
	for i := 0; i < n; i++ {
		chain[i] = core.NewWorkflowInstance(fmt.Sprintf("i%d", i), fmt.Sprintf("e%d", i))
		instances[treeKey(chain[i])] = &WorkflowInstanceRef{
			Instance:     chain[i],
			WorkflowName: fmt.Sprintf("wf%d", i),
		}
	}
	for i := 0; i < n-1; i++ {
		histories[treeKey(chain[i])] = []*history.Event{
			history.NewHistoryEvent(int64(i+1), time.Now(), history.EventType_SubWorkflowScheduled,
				&history.SubWorkflowScheduledAttributes{SubWorkflowInstance: chain[i+1]}),
		}
	}

	b := &fakeTreeBackend{
		MockBackend: &backend.MockBackend{},
		instances:   instances,
		histories:   histories,
	}

	tree, err := NewInstanceTreeBuilder(b).WithMaxNodes(3).BuildWorkflowInstanceTree(context.Background(), chain[0])
	if err != nil {
		t.Fatalf("building tree: %v", err)
	}

	if got := countTreeNodes(tree); got != 3 {
		t.Fatalf("tree nodes = %d, want 3", got)
	}
	if !tree.Truncated {
		t.Fatal("expected root to be marked truncated")
	}
	if tree.WorkflowName != "wf0" {
		t.Fatalf("root workflow_name = %q", tree.WorkflowName)
	}
}
