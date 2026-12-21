// Package propagation defines the context-propagator extension point.
//
// It lives outside the authoring API so the backend can hold configured
// propagators (they travel with Options) without importing workflow. The
// workflow package aliases ContextPropagator, so implementations keep using
// workflow.Context and workflow.Metadata.
package propagation

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
)

type ContextPropagator interface {
	// Inject injects values from context into metadata
	Inject(context.Context, *core.WorkflowMetadata) error

	// Extract extracts values from metadata into context
	Extract(context.Context, *core.WorkflowMetadata) (context.Context, error)

	// InjectFromWorkflow injects values from the workflow context into metadata
	InjectFromWorkflow(sync.Context, *core.WorkflowMetadata) error

	// ExtractToWorkflow extracts values from metadata into a workflow context
	ExtractToWorkflow(sync.Context, *core.WorkflowMetadata) (sync.Context, error)
}
