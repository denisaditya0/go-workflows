// Package dashboard provides an optional HTTP/JSON control plane for the
// engine: workflow inspection and actions, plus durable-schedule management. It
// is deliberately separate from the core packages, like diag: nothing imports it
// unless the host chooses to. The routes are unauthenticated by default; mount
// them behind your own auth (Options.Auth) or an internal network.
package dashboard

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/workflow"
)

// Reader is the read side of the backend used by the dashboard. The PostgreSQL
// backend (through diag.Backend) implements it.
type Reader interface {
	GetStats(ctx context.Context) (*backend.Stats, error)
	GetWorkflowInstancesFiltered(ctx context.Context, filter diag.InstanceFilter, afterInstanceID, afterExecutionID string, count int) ([]*diag.WorkflowInstanceRef, error)
	GetWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) (*diag.WorkflowInstanceRef, error)
	GetWorkflowInstancePayloads(ctx context.Context, instance *core.WorkflowInstance) (input, result, errPayload []byte, err error)
	GetWorkflowInstanceHistory(ctx context.Context, instance *workflow.Instance, lastSequenceID *int64) ([]*history.Event, error)
	GetWorkflowTree(ctx context.Context, instance *core.WorkflowInstance) (*diag.WorkflowInstanceTree, error)
}

// WorkflowControl is the write side, satisfied by *client.Client.
type WorkflowControl interface {
	CreateWorkflowInstanceWithInputs(ctx context.Context, options client.WorkflowInstanceOptions, workflowName string, inputs []payload.Payload) (*workflow.Instance, error)
	SignalWorkflow(ctx context.Context, instanceID string, name string, arg any) error
	CancelWorkflowInstance(ctx context.Context, instance *workflow.Instance) error
	TerminateWorkflowInstance(ctx context.Context, instance *workflow.Instance, reason string) error
	RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error
}

// ScheduleManager is satisfied by *scheduler.Scheduler.
type ScheduleManager interface {
	Create(ctx context.Context, spec scheduler.ScheduleSpec) (*backend.Schedule, error)
	Update(ctx context.Context, spec scheduler.ScheduleSpec) (*backend.Schedule, error)
	Delete(ctx context.Context, id string) error
	Get(ctx context.Context, id string) (*backend.Schedule, error)
	List(ctx context.Context) ([]*backend.Schedule, error)
	ListPage(ctx context.Context, limit int, afterID string) ([]*backend.Schedule, error)
	Pause(ctx context.Context, id string) error
	Resume(ctx context.Context, id string) error
	Trigger(ctx context.Context, id string) error
}

// Options configures the dashboard mux.
type Options struct {
	// Reader is required. Pass the backend (it implements diag.Backend).
	Reader Reader

	// Client is required. Pass client.New(backend).
	Client WorkflowControl

	// Scheduler is optional. When nil, schedule routes return 501.
	Scheduler ScheduleManager

	// Registry is optional. When set (e.g. worker.Registry()), the dashboard can
	// list registered workflow/activity names; otherwise that route returns 501.
	Registry Registry

	// Logger defaults to slog.Default().
	Logger *slog.Logger

	// Auth, when set, wraps every handler. Nil means unauthenticated.
	Auth func(http.Handler) http.Handler

	// MaxBodyBytes bounds request bodies. Defaults to 1 MiB.
	MaxBodyBytes int64

	// PageSize is the default list page size (max 200). Defaults to 50.
	PageSize int

	// StatsCacheTTL caches the backend stats result for this long so repeated
	// dashboard polls do not run full-table counts each time. Defaults to 2s; a
	// negative value disables the cache.
	StatsCacheTTL time.Duration
}
