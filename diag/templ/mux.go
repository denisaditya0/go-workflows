package templ

import (
	"context"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/history"
	"github.com/denisaditya0/go-workflows/v2/core"
	"github.com/denisaditya0/go-workflows/v2/diag"
)

// warnNoAuth logs a single startup warning when the UI is mounted without
// authentication.
var warnNoAuth sync.Once

// Options configures the diagnostic mux: authentication and the mutable
// diagnostic actions (cancel/terminate/remove).
type Options struct {
	// Auth, when set, wraps every handler in the mux. The UI renders raw
	// workflow inputs/results and offers state-changing actions, so production
	// deployments should set this (or mount behind an authenticating reverse
	// proxy). When nil the UI is unauthenticated; see the warning logged by
	// NewServeMux.
	Auth func(http.Handler) http.Handler

	// ActionGuard, when set, runs before a state-changing action. Return an error
	// to reject it with 403. Use it to enforce a CSRF token or authorization.
	ActionGuard func(*http.Request) error

	// AllowCrossOriginActions disables the default same-origin check on POST
	// actions. Enable only when an equivalent CSRF guard is in place.
	AllowCrossOriginActions bool
}

// NewServeMux returns an *http.ServeMux that serves a server-rendered diagnostics
// UI built with Go's html/template and real .html files (see templates/). It
// reads from the backend.Visibility data source; no JSON API is exposed because pages
// are rendered on the server. Use diag.NewServeMux if you need the JSON API.
//
// The UI is unauthenticated unless Options.Auth is set; it exposes workflow
// payloads, so bind to loopback or authenticate before serving beyond localhost.
// State-changing actions are same-origin by default; see Options.ActionGuard and
// Options.AllowCrossOriginActions.
//
// Routes:
//
//	GET /                              instance list + queue stats (paginated)
//	GET /{instanceID}/{executionID}    instance detail + history + tree
//	POST /{instanceID}/{executionID}/{cancel|terminate|remove}
//
// Usage:
//
//	mux := http.NewServeMux()
//	mux.Handle("/diag/", http.StripPrefix("/diag", templ.NewServeMux(b)))
func NewServeMux(backend backend.Visibility) *http.ServeMux {
	return NewServeMuxWithOptions(backend, Options{})
}

// NewServeMuxWithOptions is NewServeMux with authentication and action-guard
// options.
func NewServeMuxWithOptions(backend backend.Visibility, opts Options) *http.ServeMux {
	if opts.Auth == nil {
		warnNoAuth.Do(func() {
			log.Println("diag/templ: UI served WITHOUT authentication — workflow payloads are exposed; set templ.Options.Auth or bind to loopback only")
		})
	}

	mux := http.NewServeMux()

	var h http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.Trim(r.URL.Path, "/")
		if path == "" {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			handleHome(w, r, backend)
			return
		}

		segments := strings.Split(path, "/")
		switch len(segments) {
		case 2:
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			handleInstance(w, r, backend, segments[0], segments[1])
		case 3:
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			handleAction(w, r, backend, opts, segments[0], segments[1], segments[2])
		default:
			http.NotFound(w, r)
		}
	})

	if opts.Auth != nil {
		h = opts.Auth(h)
	}

	mux.Handle("/", securityHeaders(h))

	return mux
}

// contentSecurityPolicy restricts the UI to its own pages plus the pinned
// Bootstrap CSS/JS (served with SRI). Templates use one inline style block, so
// style-src needs 'unsafe-inline'; there is no inline script.
const contentSecurityPolicy = "default-src 'none'; " +
	"style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; " +
	"script-src 'self' https://cdn.jsdelivr.net; " +
	"img-src 'self' data:; " +
	"form-action 'self'; " +
	"base-uri 'none'; " +
	"frame-ancestors 'none'"

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", contentSecurityPolicy)
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Cache-Control", "no-store")

		next.ServeHTTP(w, r)
	})
}

func handleHome(w http.ResponseWriter, r *http.Request, b backend.Visibility) {
	q := r.URL.Query()

	count := 20
	if c := q.Get("count"); c != "" {
		if n, err := strconv.Atoi(c); err == nil {
			count = n
		}
	}
	count = diag.ClampPageSize(count, 20)

	page := 1
	if p := q.Get("page"); p != "" {
		if n, err := strconv.Atoi(p); err == nil && n > 0 {
			page = n
		}
	}

	var afterInstanceID, afterExecutionID string
	if after := q.Get("after"); after != "" {
		if parts := strings.Split(after, ":"); len(parts) == 2 {
			afterInstanceID, afterExecutionID = parts[0], parts[1]
		}
	}

	// Parse filters from query params.
	filter := backend.InstanceFilter{
		Queue:        q.Get("queue"),
		WorkflowName: q.Get("name"),
	}
	stateParam := q.Get("state")
	switch stateParam {
	case "active":
		s := core.WorkflowInstanceStateActive
		filter.State = &s
	case "continued":
		s := core.WorkflowInstanceStateContinuedAsNew
		filter.State = &s
	case "finished":
		s := core.WorkflowInstanceStateFinished
		filter.State = &s
	case "failed":
		s := core.WorkflowInstanceStateFinished
		filter.State = &s
		filter.FailedOnly = true
	case "quarantined":
		s := core.WorkflowInstanceStateFinished
		filter.State = &s
		filter.QuarantinedOnly = true
	}

	instances, err := b.GetWorkflowInstancesFiltered(r.Context(), filter, afterInstanceID, afterExecutionID, count)
	if err != nil {
		serverError(w, r, b, "loading instances", err)
		return
	}

	// Stats are best-effort; a failure shouldn't blank the whole page.
	stats, _ := b.GetStats(r.Context())

	nextAfter := ""
	if len(instances) == count {
		last := instances[len(instances)-1].Instance
		nextAfter = last.InstanceID + ":" + last.ExecutionID
	}

	// Encode the active filters so pagination/links preserve them.
	fq := url.Values{}
	if stateParam != "" {
		fq.Set("state", stateParam)
	}
	if filter.Queue != "" {
		fq.Set("queue", filter.Queue)
	}
	if filter.WorkflowName != "" {
		fq.Set("name", filter.WorkflowName)
	}

	d := homeData{
		Title:       "Instances",
		BasePath:    basePath(r),
		Instances:   instances,
		Stats:       stats,
		Count:       count,
		Page:        page,
		NextAfter:   nextAfter,
		FilterState: stateParam,
		FilterQueue: filter.Queue,
		FilterName:  filter.WorkflowName,
		FilterQuery: fq.Encode(),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := renderHome(w, d); err != nil {
		serverError(w, r, b, "rendering home", err)
	}
}

func handleInstance(w http.ResponseWriter, r *http.Request, b backend.Visibility, instanceID, executionID string) {
	instance := core.NewWorkflowInstance(instanceID, executionID)

	ref, err := b.GetWorkflowInstance(r.Context(), instance)
	if err != nil || ref == nil {
		http.NotFound(w, r)
		return
	}

	var after *int64
	if raw := r.URL.Query().Get("after"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
			after = &n
		}
	}

	hist, err := historyPage(r.Context(), b, ref.Instance, after, historyLimit(r))
	if err != nil {
		serverError(w, r, b, "loading history", err)
		return
	}

	events := make([]*backend.InstanceEvent, 0, len(hist))
	for _, e := range hist {
		events = append(events, &backend.InstanceEvent{
			ID:              e.ID,
			SequenceID:      e.SequenceID,
			Type:            e.Type.String(),
			Timestamp:       e.Timestamp,
			ScheduleEventID: e.ScheduleEventID,
			Attributes:      e.Attributes,
			VisibleAt:       e.VisibleAt,
		})
	}

	info := &backend.InstanceInfo{InstanceRef: ref, History: events}

	// Tree is best-effort.
	tree, _ := b.GetWorkflowTree(r.Context(), ref.Instance)

	// Prefer the promoted columns for the headline values; fall back to walking
	// history for rows written before the promotion migration.
	histName, histInputs, histResult, histErrJSON, histHasError := extractInstanceDetails(events)

	name := ref.WorkflowName
	if name == "" {
		name = histName
	}

	// Outcome: the state/error columns are authoritative. HasError only matters for
	// a finished instance (the badge logic ignores it for Active/ContinuedAsNew).
	hasError := ref.HasError || histHasError

	// Payloads from the promoted columns (best-effort); fall back to history-decoded.
	inputs := histInputs
	result := histResult
	errJSON := histErrJSON
	if pin, pres, perr, perr2 := b.GetWorkflowInstancePayloads(r.Context(), ref.Instance); perr2 == nil {
		info.Input, info.Result, info.Error = pin, pres, perr
		if len(pin) > 0 {
			inputs = []string{decodePayloadBytes(pin)}
		}
		if len(perr) > 0 {
			errJSON = decodePayloadBytes(perr)
			hasError = true
		} else if len(pres) > 0 {
			result = decodePayloadBytes(pres)
		}
	}

	d := instanceData{
		Title:        "Instance " + instanceID,
		BasePath:     basePath(r),
		Info:         info,
		History:      events,
		Tree:         tree,
		WorkflowName: name,
		Inputs:       inputs,
		Result:       result,
		ErrorJSON:    errJSON,
		HasError:     hasError,
		CanCancel:    ref.State == core.WorkflowInstanceStateActive,
		CanTerminate: ref.State == core.WorkflowInstanceStateActive,
		CanRemove:    ref.State != core.WorkflowInstanceStateActive,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := renderInstance(w, d); err != nil {
		serverError(w, r, b, "rendering instance", err)
	}
}

// handleAction performs a state-changing action on an instance (cancel, terminate, or
// remove) and redirects back to the instance or the list.
func handleAction(w http.ResponseWriter, r *http.Request, b backend.Visibility, opts Options, instanceID, executionID, action string) {
	if !opts.AllowCrossOriginActions && !sameOrigin(r) {
		http.Error(w, "cross-origin action rejected", http.StatusForbidden)
		return
	}
	if opts.ActionGuard != nil {
		if err := opts.ActionGuard(r); err != nil {
			http.Error(w, "action rejected", http.StatusForbidden)
			return
		}
	}

	instance := core.NewWorkflowInstance(instanceID, executionID)
	ctx := r.Context()

	var err error
	switch action {
	case "cancel":
		err = b.CancelWorkflowInstance(ctx, instance, history.NewWorkflowCancellationEvent(time.Now()))
	case "terminate":
		terminator, ok := b.(backend.WorkflowTerminator)
		if !ok {
			http.Error(w, "terminate is not supported by this backend", http.StatusNotImplemented)
			return
		}
		err = terminator.TerminateWorkflowInstance(ctx, instance, history.NewPendingEvent(
			time.Now(),
			history.EventType_WorkflowExecutionTerminated,
			&history.WorkflowExecutionTerminatedAttributes{Reason: "diag"},
		))
	case "remove":
		err = b.RemoveWorkflowInstance(ctx, instance)
	default:
		http.NotFound(w, r)
		return
	}

	if err != nil {
		b.Options().Logger.ErrorContext(ctx, "instance action failed",
			"action", action, "error", err,
			"instance_id", instanceID, "execution_id", executionID)
		http.Error(w, action+" failed", http.StatusBadRequest)
		return
	}

	if action == "remove" {
		http.Redirect(w, r, basePath(r)+"/", http.StatusSeeOther)
		return
	}

	http.Redirect(w, r, basePath(r)+"/"+instanceID+"/"+executionID, http.StatusSeeOther)
}

// sameOrigin reports whether the request's Origin (or Referer) matches its Host.
// State-changing actions require one of them so a cross-site form post cannot
// trigger cancel/terminate/remove through a cookie-authenticated deployment.
func sameOrigin(r *http.Request) bool {
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		return err == nil && u.Host == r.Host
	}
	if ref := r.Header.Get("Referer"); ref != "" {
		u, err := url.Parse(ref)
		return err == nil && u.Host == r.Host
	}
	return false
}

const (
	defaultHistoryLimit = 500
	maxHistoryLimit     = 5000
)

func serverError(w http.ResponseWriter, r *http.Request, b backend.Visibility, msg string, err error) {
	b.Options().Logger.ErrorContext(r.Context(), msg, "error", err, "path", r.URL.Path)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

func historyLimit(r *http.Request) int {
	raw := r.URL.Query().Get("history_limit")
	if raw == "" {
		return defaultHistoryLimit
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultHistoryLimit
	}
	if n > maxHistoryLimit {
		return maxHistoryLimit
	}
	return n
}

func historyPage(ctx context.Context, b backend.Visibility, instance *core.WorkflowInstance, after *int64, limit int) ([]*history.Event, error) {
	if pager, ok := b.(backend.HistoryPager); ok {
		return pager.GetWorkflowInstanceHistoryPage(ctx, instance, after, limit)
	}

	events, err := b.GetWorkflowInstanceHistory(ctx, instance, nil)
	if err != nil {
		return nil, err
	}
	if after != nil {
		filtered := make([]*history.Event, 0, len(events))
		for _, event := range events {
			if event.SequenceID > *after {
				filtered = append(filtered, event)
			}
		}
		events = filtered
	}
	if limit > 0 && len(events) > limit {
		events = events[:limit]
	}
	return events, nil
}

// basePath reconstructs the external mount prefix for building absolute links.
// When the handler is mounted via http.StripPrefix("/templ", ...), r.URL.Path is
// stripped but r.RequestURI retains the full path, so the prefix is the part of
// RequestURI preceding the (stripped) URL path. Returns a prefix WITHOUT a
// trailing slash (e.g. "/templ"), or "" when mounted at root.
func basePath(r *http.Request) string {
	reqPath := r.RequestURI
	if i := strings.IndexByte(reqPath, '?'); i >= 0 {
		reqPath = reqPath[:i]
	}

	urlPath := r.URL.Path
	if strings.HasSuffix(reqPath, urlPath) {
		prefix := strings.TrimSuffix(reqPath, urlPath)
		return strings.TrimRight(prefix, "/")
	}

	return ""
}
