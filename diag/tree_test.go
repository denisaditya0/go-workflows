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
	"github.com/stretchr/testify/require"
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

func (f *fakeTreeBackend) GetWorkflowInstanceHistoryPage(_ context.Context, instance *workflow.Instance, after *int64, limit int) ([]*history.Event, error) {
	events := f.histories[treeKey(instance)]

	start := 0
	if after != nil {
		start = len(events)
		for i, e := range events {
			if e.SequenceID > *after {
				start = i
				break
			}
		}
	}

	end := start + limit
	if limit <= 0 || end > len(events) {
		end = len(events)
	}
	return events[start:end], nil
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

func TestInstanceTreeBuilder_MaxHistoryPerNode(t *testing.T) {
	root := core.NewWorkflowInstance("i0", "e0")
	child := core.NewWorkflowInstance("i1", "e1")

	instances := map[string]*WorkflowInstanceRef{
		treeKey(root):  {Instance: root, WorkflowName: "root"},
		treeKey(child): {Instance: child, WorkflowName: "child"},
	}
	// The sub-workflow event is the third event; a two-event cap must hide it.
	histories := map[string][]*history.Event{
		treeKey(root): {
			history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{Name: "root"}),
			history.NewHistoryEvent(2, time.Now(), history.EventType_WorkflowTaskStarted, &history.WorkflowTaskStartedAttributes{}),
			history.NewHistoryEvent(3, time.Now(), history.EventType_SubWorkflowScheduled, &history.SubWorkflowScheduledAttributes{SubWorkflowInstance: child}),
		},
	}

	b := &fakeTreeBackend{MockBackend: &backend.MockBackend{}, instances: instances, histories: histories}

	tree, err := NewInstanceTreeBuilder(b).WithMaxNodes(10).WithMaxHistoryPerNode(2).BuildWorkflowInstanceTree(context.Background(), root)
	if err != nil {
		t.Fatalf("building tree: %v", err)
	}

	if got := countTreeNodes(tree); got != 1 {
		t.Fatalf("tree nodes = %d, want 1 (child beyond history cap)", got)
	}
	if !tree.Truncated {
		t.Fatal("expected root to be marked truncated")
	}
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

// TestInstanceTreeBuilder_MissingInstanceReference verifies a backend returning
// no reference yields an error instead of a nil dereference.
func TestInstanceTreeBuilder_MissingInstanceReference(t *testing.T) {
	b := &fakeTreeBackend{
		MockBackend: &backend.MockBackend{},
		instances:   map[string]*WorkflowInstanceRef{},
		histories:   map[string][]*history.Event{},
	}

	root := core.NewWorkflowInstance("missing", "execution")

	_, err := NewInstanceTreeBuilder(b).BuildWorkflowInstanceTree(context.Background(), root)
	require.Error(t, err)

	_, err = NewInstanceTreeBuilder(b).getRoot(context.Background(), nil)
	require.ErrorContains(t, err, "instance reference is missing")
}

// TestInstanceTreeBuilder_MalformedHistoryEntries verifies nil events and events
// whose attributes did not decode are skipped instead of panicking.
func TestInstanceTreeBuilder_MalformedHistoryEntries(t *testing.T) {
	root := core.NewWorkflowInstance("i-malformed", "e-malformed")

	b := &fakeTreeBackend{
		MockBackend: &backend.MockBackend{},
		instances: map[string]*WorkflowInstanceRef{
			treeKey(root): {Instance: root, WorkflowName: "root"},
		},
		histories: map[string][]*history.Event{
			treeKey(root): {
				nil,
				{ID: "e1", Type: history.EventType_WorkflowExecutionStarted},
				{ID: "e2", Type: history.EventType_SubWorkflowScheduled},
				{ID: "e3", Type: history.EventType_WorkflowExecutionFinished},
			},
		},
	}

	tree, err := NewInstanceTreeBuilder(b).BuildWorkflowInstanceTree(context.Background(), root)
	require.NoError(t, err)
	require.Equal(t, 1, countTreeNodes(tree), "malformed events must not add children")
}
