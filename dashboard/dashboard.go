package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

const (
	defaultMaxBodyBytes  = 1 << 20 // 1 MiB
	defaultPageSize      = 50
	maxPageSize          = 200
	defaultStatsCacheTTL = 2 * time.Second
	defaultHistoryLimit  = 500
	maxHistoryLimit      = 5000
)

type dashboard struct {
	opts     Options
	logger   *slog.Logger
	maxBody  int64
	pageSize int

	statsMu     sync.Mutex
	stats       *engine.Stats
	statsExpiry time.Time
	statsTTL    time.Duration

	historyLimit int
}

// warnNoAuth makes the unauthenticated default visible once per process, like
// diag/templ does. The dashboard fails open for local development; silence is
// the one thing it must not do.
var warnNoAuth sync.Once

// NewServeMux returns the dashboard JSON API mux. Reader and Client are required;
// the mux is unauthenticated unless Options.Auth is set.
func NewServeMux(opts Options) *http.ServeMux {
	if opts.Reader == nil {
		panic("dashboard: Options.Reader is required")
	}
	if opts.Client == nil {
		panic("dashboard: Options.Client is required")
	}

	d := &dashboard{
		opts:         opts,
		logger:       opts.Logger,
		maxBody:      opts.MaxBodyBytes,
		pageSize:     opts.PageSize,
		statsTTL:     opts.StatsCacheTTL,
		historyLimit: opts.HistoryLimit,
	}
	if d.logger == nil {
		d.logger = slog.Default()
	}
	if opts.Auth == nil {
		warnNoAuth.Do(func() {
			d.logger.Warn("dashboard: no authentication configured; the JSON API exposes workflow payloads and " +
				"state-changing routes. Set Options.Auth or mount behind an authenticating proxy, and bind to loopback.")
		})
	}
	if d.maxBody <= 0 {
		d.maxBody = defaultMaxBodyBytes
	}
	if d.pageSize <= 0 {
		d.pageSize = defaultPageSize
	}
	if d.pageSize > maxPageSize {
		d.pageSize = maxPageSize
	}
	if d.statsTTL == 0 {
		d.statsTTL = defaultStatsCacheTTL
	}
	if d.historyLimit <= 0 {
		d.historyLimit = defaultHistoryLimit
	}
	if d.historyLimit > maxHistoryLimit {
		d.historyLimit = maxHistoryLimit
	}

	mux := http.NewServeMux()

	d.handle(mux, "GET /api/stats", d.handleStats)
	d.handle(mux, "GET /api/registry", d.handleRegistry)

	d.handle(mux, "GET /api/instances", d.handleListInstances)
	d.handle(mux, "POST /api/instances", d.handleCreateInstance)
	d.handle(mux, "GET /api/instances/{instanceID}/{executionID}", d.handleGetInstance)
	d.handle(mux, "GET /api/instances/{instanceID}/{executionID}/tree", d.handleGetTree)
	d.handle(mux, "POST /api/instances/{instanceID}/{executionID}/signal", d.handleSignal)
	d.handle(mux, "POST /api/instances/{instanceID}/{executionID}/cancel", d.handleCancel)
	d.handle(mux, "POST /api/instances/{instanceID}/{executionID}/terminate", d.handleTerminate)
	d.handle(mux, "POST /api/instances/{instanceID}/{executionID}/remove", d.handleRemove)

	d.handle(mux, "GET /api/schedules", d.handleListSchedules)
	d.handle(mux, "POST /api/schedules", d.handleCreateSchedule)
	d.handle(mux, "GET /api/schedules/{id}", d.handleGetSchedule)
	d.handle(mux, "PUT /api/schedules/{id}", d.handleUpdateSchedule)
	d.handle(mux, "DELETE /api/schedules/{id}", d.handleDeleteSchedule)
	d.handle(mux, "POST /api/schedules/{id}/pause", d.handlePauseSchedule)
	d.handle(mux, "POST /api/schedules/{id}/resume", d.handleResumeSchedule)
	d.handle(mux, "POST /api/schedules/{id}/trigger", d.handleTriggerSchedule)

	d.handle(mux, "GET /api/queues/{queue}", d.handleGetQueue)
	d.handle(mux, "POST /api/queues/{queue}/pause", d.handlePauseQueue)
	d.handle(mux, "POST /api/queues/{queue}/resume", d.handleResumeQueue)
	d.handle(mux, "PUT /api/queues/{queue}/rate-limit", d.handleSetQueueRateLimit)
	d.handle(mux, "DELETE /api/queues/{queue}/rate-limit", d.handleClearQueueRateLimit)

	return mux
}

func (d *dashboard) handle(mux *http.ServeMux, pattern string, h http.HandlerFunc) {
	var handler http.Handler = h
	handler = d.protectStateChanges(handler)
	if d.opts.Auth != nil {
		handler = d.opts.Auth(handler)
	}
	mux.Handle(pattern, securityHeaders(handler))
}

// protectStateChanges rejects state-changing requests that a browser marks as
// cross-origin (Origin/Referer naming another host) and then runs
// Options.ActionGuard when set. Requests without those headers are treated as
// non-browser clients; their bodies must still be application/json.
func (d *dashboard) protectStateChanges(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			next.ServeHTTP(w, r)
			return
		}

		if !d.opts.AllowCrossOriginActions && !sameOriginOrNoOrigin(r) {
			writeError(w, http.StatusForbidden, "cross-origin state-changing requests are not allowed")
			return
		}

		if d.opts.ActionGuard != nil {
			if err := d.opts.ActionGuard(r); err != nil {
				d.logger.WarnContext(r.Context(), "dashboard action rejected",
					"error", err, "method", r.Method, "path", r.URL.Path)
				writeError(w, http.StatusForbidden, "action rejected")
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

// sameOriginOrNoOrigin accepts requests without Origin/Referer (non-browser
// clients) and rejects those whose Origin or Referer names another host.
func sameOriginOrNoOrigin(r *http.Request) bool {
	for _, header := range []string{"Origin", "Referer"} {
		value := r.Header.Get(header)
		if value == "" {
			continue
		}

		u, err := url.Parse(value)
		if err != nil || u.Host != r.Host {
			return false
		}
	}

	return true
}

// securityHeaders marks dashboard responses as non-cacheable (they can contain
// payloads), blocks content sniffing, and forbids the API from being framed or
// loading anything.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

// serverError logs the underlying error and returns a generic message so internal
// details (SQL/driver errors) are not exposed to clients.
func (d *dashboard) serverError(w http.ResponseWriter, r *http.Request, msg string, err error) {
	d.logger.ErrorContext(r.Context(), msg, "error", err, "method", r.Method, "path", r.URL.Path)
	writeError(w, http.StatusInternalServerError, "internal error")
}

// getStats caches the backend stats result briefly. The cache serializes concurrent
// misses (a stampede would otherwise run several full-table counts at once).
func (d *dashboard) getStats(ctx context.Context) (*engine.Stats, error) {
	if d.statsTTL < 0 {
		return d.opts.Reader.GetStats(ctx)
	}

	d.statsMu.Lock()
	defer d.statsMu.Unlock()

	if d.stats != nil && time.Now().Before(d.statsExpiry) {
		return d.stats, nil
	}

	stats, err := d.opts.Reader.GetStats(ctx)
	if err != nil {
		return nil, err
	}
	d.stats = stats
	d.statsExpiry = time.Now().Add(d.statsTTL)
	return stats, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// decode reads a bounded JSON body into v. It requires an application/json
// content type (a cross-site form cannot send that without a CORS preflight) and
// rejects trailing data. It returns false after writing an error.
func (d *dashboard) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "requests with a body must use Content-Type: application/json")
		return false
	}

	r.Body = http.MaxBytesReader(w, r.Body, d.maxBody)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		d.logger.DebugContext(r.Context(), "decoding request body", "error", err, "path", r.URL.Path)
		writeError(w, http.StatusBadRequest, jsonErrorMessage(err))
		return false
	}

	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request body must contain a single JSON value")
		return false
	}

	return true
}

// decodeOptional is decode, but an empty body is accepted (e.g. terminate with no
// reason). Useful for chunked requests where ContentLength is unknown.
func (d *dashboard) decodeOptional(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, d.maxBody)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil || errors.Is(err, io.EOF) {
		return true
	}

	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return false
	}
	d.logger.DebugContext(r.Context(), "decoding request body", "error", err, "path", r.URL.Path)
	writeError(w, http.StatusBadRequest, jsonErrorMessage(err))
	return false
}

// jsonErrorMessage maps a JSON decoding error to a client-facing message that
// identifies the offending field without exposing internal Go type or struct
// details.
func jsonErrorMessage(err error) string {
	var ute *json.UnmarshalTypeError
	if errors.As(err, &ute) && ute.Field != "" {
		return "invalid value for field " + ute.Field
	}
	return "invalid request body"
}

// rawJSON embeds valid JSON as-is; otherwise it returns a JSON string. Empty input
// is omitted.
func rawJSON(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	if json.Valid(b) {
		return json.RawMessage(b)
	}
	quoted, _ := json.Marshal(string(b))
	return json.RawMessage(quoted)
}

func instanceFromPath(r *http.Request) *core.WorkflowInstance {
	return core.NewWorkflowInstance(r.PathValue("instanceID"), r.PathValue("executionID"))
}
