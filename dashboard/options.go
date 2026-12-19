// Package dashboard is an optional HTTP/JSON control plane: workflow inspection
// and actions, schedule management, and registry listing. Like diag, it is not
// wired into the engine. Routes are unauthenticated unless Options.Auth is set.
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
	"github.com/denisaditya0/go-workflows/worker"
	"github.com/denisaditya0/go-workflows/workflow"
)

// Reader is the read side of the backend. The PostgreSQL backend implements it.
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

// QueueControl is optional runtime admission control for worker queues,
// satisfied by *worker.Worker and *worker.WorkflowOrchestrator. When nil, queue
// routes return 501 Not Implemented.
type QueueControl interface {
	PauseQueue(queue workflow.Queue) error
	ResumeQueue(queue workflow.Queue) error
	IsQueuePaused(queue workflow.Queue) bool
	SetActivityRateLimit(queue workflow.Queue, limit worker.QueueRateLimit) error
	ClearActivityRateLimit(queue workflow.Queue) error
	ActivityRateLimit(queue workflow.Queue) (worker.QueueRateLimit, bool)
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

	// QueueControl is optional runtime admission control (pause/resume and
	// activity rate limits). Pass the worker.Worker handling the queues. When
	// nil, queue routes return 501.
	QueueControl QueueControl

	// Registry is optional. When set (e.g. worker.Registry()), the dashboard can
	// list registered workflow/activity names; otherwise that route returns 501.
	Registry Registry

	// Logger defaults to slog.Default().
	Logger *slog.Logger

	// Auth, when set, wraps every handler. Nil means unauthenticated: the API
	// exposes workflow payloads and state-changing routes, so set this (or mount
	// behind an authenticating proxy) and keep the port internal. A warning is
	// logged once when Auth is nil.
	Auth func(http.Handler) http.Handler

	// ActionGuard, when set, runs before every state-changing request (anything
	// other than GET/HEAD/OPTIONS). Return an error to reject it with 403. Use it
	// to enforce a CSRF token or extra authorization.
	ActionGuard func(*http.Request) error

	// AllowCrossOriginActions disables the default same-origin check on
	// state-changing requests. Bodies must always be application/json (a
	// cross-site form cannot send that without a CORS preflight), and requests
	// without Origin/Referer are treated as non-browser clients. Enable this only
	// together with ActionGuard or an equivalent CSRF control.
	AllowCrossOriginActions bool

	// MaxBodyBytes bounds request bodies. Defaults to 1 MiB.
	MaxBodyBytes int64

	// PageSize is the default list page size (max 200). Defaults to 50.
	PageSize int

	// HistoryLimit caps events returned when history is requested. Defaults to 500,
	// max 5000. Callers may override with ?history_limit=.
	HistoryLimit int

	// StatsCacheTTL caches the backend stats result for this long so repeated
	// dashboard polls do not run full-table counts each time. Defaults to 2s; a
	// negative value disables the cache.
	StatsCacheTTL time.Duration
}
