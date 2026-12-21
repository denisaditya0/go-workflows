// Package diag is the optional diagnostics surface. The read models it exposes
// live in backend so the control plane does not import this package; the aliases
// below keep the historical names available to callers of diag.
package diag

import "github.com/denisaditya0/go-workflows/v2/backend"

// WorkflowInstanceRef is an alias of backend.InstanceRef kept for callers that
// imported the read models from diag.
//
// Deprecated: use backend.InstanceRef.
type WorkflowInstanceRef = backend.InstanceRef

// Event is an alias of backend.InstanceEvent kept for callers that imported the
// read models from diag.
//
// Deprecated: use backend.InstanceEvent.
type Event = backend.InstanceEvent

// WorkflowInstanceInfo is an alias of backend.InstanceInfo kept for callers that
// imported the read models from diag.
//
// Deprecated: use backend.InstanceInfo.
type WorkflowInstanceInfo = backend.InstanceInfo

// WorkflowInstanceTree is an alias of backend.InstanceTree kept for callers that
// imported the read models from diag.
//
// Deprecated: use backend.InstanceTree.
type WorkflowInstanceTree = backend.InstanceTree

// Backend is an alias of backend.Visibility kept for callers that imported the
// diagnostics read interface from diag.
//
// Deprecated: use backend.Visibility.
type Backend = backend.Visibility

// InstanceCursor is an alias of backend.InstanceCursor kept for callers that
// imported the read models from diag.
//
// Deprecated: use backend.InstanceCursor.
type InstanceCursor = backend.InstanceCursor

// InstanceCursorPager is an alias of backend.InstanceCursorPager kept for
// callers that imported the read models from diag.
//
// Deprecated: use backend.InstanceCursorPager.
type InstanceCursorPager = backend.InstanceCursorPager

// InstanceFilter is an alias of backend.InstanceFilter kept for callers that
// imported the read models from diag.
//
// Deprecated: use backend.InstanceFilter.
type InstanceFilter = backend.InstanceFilter

// NewInstanceTreeBuilder is kept for callers that imported the builder from diag.
//
// Deprecated: use backend.NewInstanceTreeBuilder.
func NewInstanceTreeBuilder(db Backend) *backend.InstanceTreeBuilder {
	return backend.NewInstanceTreeBuilder(db)
}
