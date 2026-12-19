// Package diag is the optional diagnostics surface. The read models it exposes
// live in backend so the control plane does not import this package; the aliases
// below keep the historical names available to callers of diag.
package diag

import "github.com/denisaditya0/go-workflows/backend"

// Deprecated: use backend.InstanceRef. Kept for compatibility with code that
// imported the diag read models directly.
type WorkflowInstanceRef = backend.InstanceRef

// Deprecated: use backend.InstanceEvent.
type Event = backend.InstanceEvent

// Deprecated: use backend.InstanceInfo.
type WorkflowInstanceInfo = backend.InstanceInfo

// Deprecated: use backend.InstanceTree.
type WorkflowInstanceTree = backend.InstanceTree

// Deprecated: use backend.Visibility.
type Backend = backend.Visibility

// Deprecated: use backend.InstanceCursor.
type InstanceCursor = backend.InstanceCursor

// Deprecated: use backend.InstanceCursorPager.
type InstanceCursorPager = backend.InstanceCursorPager

// Deprecated: use backend.InstanceFilter.
type InstanceFilter = backend.InstanceFilter

// NewInstanceTreeBuilder is kept for callers that imported the builder from diag.
//
// Deprecated: use backend.NewInstanceTreeBuilder.
func NewInstanceTreeBuilder(db Backend) *backend.InstanceTreeBuilder {
	return backend.NewInstanceTreeBuilder(db)
}
