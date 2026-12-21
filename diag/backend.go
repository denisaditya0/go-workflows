// Package diag is the optional diagnostics surface. The read models it exposes
// live in backend so the control plane does not import this package; the aliases
// below keep the historical names available to callers of diag.
package diag

import "github.com/denisaditya0/go-workflows/v2/engine"

// WorkflowInstanceRef is an alias of engine.InstanceRef kept for callers that
// imported the read models from diag.
//
// Deprecated: use engine.InstanceRef.
type WorkflowInstanceRef = engine.InstanceRef

// Event is an alias of engine.InstanceEvent kept for callers that imported the
// read models from diag.
//
// Deprecated: use engine.InstanceEvent.
type Event = engine.InstanceEvent

// WorkflowInstanceInfo is an alias of engine.InstanceInfo kept for callers that
// imported the read models from diag.
//
// Deprecated: use engine.InstanceInfo.
type WorkflowInstanceInfo = engine.InstanceInfo

// WorkflowInstanceTree is an alias of engine.InstanceTree kept for callers that
// imported the read models from diag.
//
// Deprecated: use engine.InstanceTree.
type WorkflowInstanceTree = engine.InstanceTree

// Backend is an alias of engine.Visibility kept for callers that imported the
// diagnostics read interface from diag.
//
// Deprecated: use engine.Visibility.
type Backend = engine.Visibility

// InstanceCursor is an alias of engine.InstanceCursor kept for callers that
// imported the read models from diag.
//
// Deprecated: use engine.InstanceCursor.
type InstanceCursor = engine.InstanceCursor

// InstanceCursorPager is an alias of engine.InstanceCursorPager kept for
// callers that imported the read models from diag.
//
// Deprecated: use engine.InstanceCursorPager.
type InstanceCursorPager = engine.InstanceCursorPager

// InstanceFilter is an alias of engine.InstanceFilter kept for callers that
// imported the read models from diag.
//
// Deprecated: use engine.InstanceFilter.
type InstanceFilter = engine.InstanceFilter

// NewInstanceTreeBuilder is kept for callers that imported the builder from diag.
//
// Deprecated: use engine.NewInstanceTreeBuilder.
func NewInstanceTreeBuilder(db Backend) *engine.InstanceTreeBuilder {
	return engine.NewInstanceTreeBuilder(db)
}
