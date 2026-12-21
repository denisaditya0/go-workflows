// Package metadata holds the workflow metadata map. The type moved to core so
// backend and workflow can share it without an import between them; this
// package keeps the historical name available.
package metadata

import "github.com/denisaditya0/go-workflows/v2/core"

// WorkflowMetadata is the per-instance key/value metadata.
//
// Deprecated: use core.WorkflowMetadata.
type WorkflowMetadata = core.WorkflowMetadata
