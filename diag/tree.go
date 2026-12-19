package diag

import (
	"context"
	"fmt"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/core"
)

const (
	defaultMaxTreeNodes      = 1000
	defaultMaxHistoryPerNode = 10000
	treeHistoryPageSize      = 500
)

type instanceTreeBuilder struct {
	b                 Backend
	instanceByID      map[string]*WorkflowInstanceRef
	maxNodes          int
	maxHistoryPerNode int
}

func NewInstanceTreeBuilder(db Backend) *instanceTreeBuilder {
	return &instanceTreeBuilder{
		b:                 db,
		instanceByID:      map[string]*WorkflowInstanceRef{},
		maxNodes:          defaultMaxTreeNodes,
		maxHistoryPerNode: defaultMaxHistoryPerNode,
	}
}

// WithMaxNodes caps how many nodes the tree may contain (0 = unlimited). When the
// cap is hit the root is marked Truncated and traversal stops.
func (itb *instanceTreeBuilder) WithMaxNodes(n int) *instanceTreeBuilder {
	itb.maxNodes = n
	return itb
}

// WithMaxHistoryPerNode caps how many history events are scanned per node (0 =
// unlimited). Truncation is reported on the root.
func (itb *instanceTreeBuilder) WithMaxHistoryPerNode(n int) *instanceTreeBuilder {
	itb.maxHistoryPerNode = n
	return itb
}

func (itb *instanceTreeBuilder) BuildWorkflowInstanceTree(ctx context.Context, instance *core.WorkflowInstance) (*WorkflowInstanceTree, error) {
	instanceState, err := itb.getInstance(ctx, instance)
	if err != nil {
		return nil, fmt.Errorf("getting instance: %w", err)
	}

	// Get root instance of tree
	rootInstance, err := itb.getRoot(ctx, instanceState)
	if err != nil {
		return nil, fmt.Errorf("getting root instance: %w", err)
	}

	if rootInstance == nil {
		return nil, fmt.Errorf("no root instance found")
	}

	root := &WorkflowInstanceTree{
		WorkflowInstanceRef: rootInstance,
		Children:            []*WorkflowInstanceTree{},
	}

	s := []*WorkflowInstanceTree{root}
	seen := map[string]struct{}{treeKey(root.Instance): {}}
	truncated := false
	for len(s) > 0 {
		node := s[0]
		s = s[1:]

		name, hasError, children, historyTruncated, err := itb.getNameAndChildren(ctx, node.Instance)
		if err != nil {
			return nil, fmt.Errorf("getting children of instance %s: %w", node.Instance.InstanceID, err)
		}
		if historyTruncated {
			truncated = true
		}

		// Prefer the promoted columns (populated on the embedded ref by the diag
		// query): workflow_name is set at create time, and the error column
		// distinguishes failed from completed (#469). Fall back to the
		// history-derived values for rows predating the promotion migration.
		node.WorkflowName = firstNonEmpty(refWorkflowName(node.WorkflowInstanceRef), name)
		node.Error = refHasError(node.WorkflowInstanceRef) || hasError

		for _, child := range children {
			key := treeKey(child.Instance)
			if _, ok := seen[key]; ok {
				continue
			}
			if itb.maxNodes > 0 && len(seen) >= itb.maxNodes {
				truncated = true
				break
			}
			seen[key] = struct{}{}

			t := &WorkflowInstanceTree{
				WorkflowInstanceRef: child,
				Children:            []*WorkflowInstanceTree{},
			}

			// Enqueue
			s = append(s, t)

			// Add to current node
			node.Children = append(node.Children, t)
		}

		if truncated {
			break
		}
	}

	root.Truncated = truncated

	return root, nil
}

func (itb *instanceTreeBuilder) getRoot(ctx context.Context, instanceRef *WorkflowInstanceRef) (*WorkflowInstanceRef, error) {
	if instanceRef == nil || instanceRef.Instance == nil {
		return nil, fmt.Errorf("instance reference is missing")
	}

	parentInstance := instanceRef.Instance.Parent
	for parentInstance != nil {
		var err error
		instanceRef, err = itb.getInstance(ctx, parentInstance)
		if err != nil {
			return nil, err
		}

		parentInstance = instanceRef.Instance.Parent
	}

	return instanceRef, nil
}

func (itb *instanceTreeBuilder) getNameAndChildren(ctx context.Context, instance *core.WorkflowInstance) (string, bool, []*WorkflowInstanceRef, bool, error) {
	h, truncated, err := itb.loadHistory(ctx, instance)
	if err != nil {
		return "", false, nil, false, fmt.Errorf("getting instance history: %w", err)
	}

	workflowName := ""
	hasError := false

	var children []*WorkflowInstanceRef
	for _, event := range h {
		if event == nil {
			continue
		}

		switch event.Type {
		case history.EventType_SubWorkflowScheduled:
			// Legacy or out-of-band rows may not decode into this attribute type.
			attrs, ok := event.Attributes.(*history.SubWorkflowScheduledAttributes)
			if !ok || attrs.SubWorkflowInstance == nil {
				continue
			}

			childInstance, err := itb.getInstance(ctx, attrs.SubWorkflowInstance)
			if err != nil {
				return "", false, nil, false, fmt.Errorf("getting child instance: %w", err)
			}

			children = append(children, childInstance)

		case history.EventType_WorkflowExecutionStarted:
			if attrs, ok := event.Attributes.(*history.ExecutionStartedAttributes); ok {
				workflowName = attrs.Name
			}

		case history.EventType_WorkflowExecutionFinished:
			// Check if the workflow finished with an error
			if attrs, ok := event.Attributes.(*history.ExecutionCompletedAttributes); ok && attrs.Error != nil {
				hasError = true
			}
		}
	}

	return workflowName, hasError, children, truncated, nil
}

// loadHistory returns a node's history up to maxHistoryPerNode, paging through the
// backend when it supports it. The bool reports whether the history was truncated.
func (itb *instanceTreeBuilder) loadHistory(ctx context.Context, instance *core.WorkflowInstance) ([]*history.Event, bool, error) {
	if pager, ok := itb.b.(backend.HistoryPager); ok {
		var all []*history.Event
		var after *int64
		for {
			page, err := pager.GetWorkflowInstanceHistoryPage(ctx, instance, after, treeHistoryPageSize)
			if err != nil {
				return nil, false, err
			}
			if len(page) == 0 {
				break
			}
			all = append(all, page...)
			if itb.maxHistoryPerNode > 0 && len(all) >= itb.maxHistoryPerNode {
				return all[:itb.maxHistoryPerNode], true, nil
			}
			last := page[len(page)-1].SequenceID
			after = &last
			if len(page) < treeHistoryPageSize {
				break
			}
		}
		return all, false, nil
	}

	events, err := itb.b.GetWorkflowInstanceHistory(ctx, instance, nil)
	if err != nil {
		return nil, false, err
	}
	if itb.maxHistoryPerNode > 0 && len(events) > itb.maxHistoryPerNode {
		return events[:itb.maxHistoryPerNode], true, nil
	}
	return events, false, nil
}

func (itb *instanceTreeBuilder) getInstance(ctx context.Context, instance *core.WorkflowInstance) (*WorkflowInstanceRef, error) {
	instanceKey := treeKey(instance)

	if instanceRef, ok := itb.instanceByID[instanceKey]; ok {
		return instanceRef, nil
	}

	instanceRef, err := itb.b.GetWorkflowInstance(ctx, instance)
	if err != nil {
		return nil, err
	}
	if instanceRef == nil {
		return nil, fmt.Errorf("instance %s not found", instanceKey)
	}

	itb.instanceByID[instanceKey] = instanceRef

	return instanceRef, nil
}

func treeKey(instance *core.WorkflowInstance) string {
	return instance.InstanceID + ":" + instance.ExecutionID
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func refWorkflowName(ref *WorkflowInstanceRef) string {
	if ref == nil {
		return ""
	}
	return ref.WorkflowName
}

func refHasError(ref *WorkflowInstanceRef) bool {
	return ref != nil && ref.HasError
}
