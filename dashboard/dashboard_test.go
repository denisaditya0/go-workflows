package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/stretchr/testify/require"
)

// --- fakes ---

type fakeReader struct {
	instances  []*diag.WorkflowInstanceRef
	statsCalls int
	lastFilter diag.InstanceFilter
	lastCursor *diag.InstanceCursor
}

func (f *fakeReader) GetStats(context.Context) (*backend.Stats, error) {
	f.statsCalls++
	return &backend.Stats{ActiveWorkflowInstances: int64(len(f.instances))}, nil
}

func (f *fakeReader) GetWorkflowInstancesAfter(_ context.Context, filter diag.InstanceFilter, cursor *diag.InstanceCursor, _ int) ([]*diag.WorkflowInstanceRef, error) {
	f.lastFilter = filter
	f.lastCursor = cursor
	return f.instances, nil
}

func (f *fakeReader) GetWorkflowInstancesFiltered(_ context.Context, filter diag.InstanceFilter, _, _ string, _ int) ([]*diag.WorkflowInstanceRef, error) {
	f.lastFilter = filter
	return f.instances, nil
}

func (f *fakeReader) GetWorkflowInstance(context.Context, *core.WorkflowInstance) (*diag.WorkflowInstanceRef, error) {
	if len(f.instances) == 0 {
		return nil, nil
	}
	return f.instances[0], nil
}

func (f *fakeReader) GetWorkflowInstancePayloads(context.Context, *core.WorkflowInstance) ([]byte, []byte, []byte, error) {
	return []byte(`"in"`), []byte(`42`), nil, nil
}

func (f *fakeReader) GetWorkflowInstanceHistory(context.Context, *workflow.Instance, *int64) ([]*history.Event, error) {
	return nil, nil
}

func (f *fakeReader) GetWorkflowTree(context.Context, *core.WorkflowInstance) (*diag.WorkflowInstanceTree, error) {
	if len(f.instances) == 0 {
		return nil, nil
	}
	return &diag.WorkflowInstanceTree{WorkflowInstanceRef: f.instances[0]}, nil
}

type fakeControl struct {
	createdName  string
	createdInput payload.Payload
	signals      int
	cancels      int
	terminates   int
	removes      int
}

func (f *fakeControl) CreateWorkflowInstanceWithInputs(_ context.Context, opts client.WorkflowInstanceOptions, name string, inputs []payload.Payload) (*workflow.Instance, error) {
	f.createdName = name
	if len(inputs) > 0 {
		f.createdInput = inputs[0]
	}
	return core.NewWorkflowInstance(opts.InstanceID, "exec"), nil
}

func (f *fakeControl) SignalWorkflow(context.Context, string, string, any) error {
	f.signals++
	return nil
}

func (f *fakeControl) CancelWorkflowInstance(context.Context, *workflow.Instance) error {
	f.cancels++
	return nil
}

func (f *fakeControl) TerminateWorkflowInstance(context.Context, *workflow.Instance, string) error {
	f.terminates++
	return nil
}

func (f *fakeControl) RemoveWorkflowInstance(context.Context, *core.WorkflowInstance) error {
	f.removes++
	return nil
}

type fakeScheduler struct {
	schedules map[string]*backend.Schedule
	updates   int
	createErr error
}

func newFakeScheduler() *fakeScheduler {
	return &fakeScheduler{schedules: map[string]*backend.Schedule{}}
}

func (f *fakeScheduler) Create(_ context.Context, spec scheduler.ScheduleSpec) (*backend.Schedule, error) {
	if f.createErr != nil {
		return nil, f.createErr
	}
	if _, ok := f.schedules[spec.ID]; ok {
		return nil, fmt.Errorf("schedule %q already exists", spec.ID)
	}
	enabled := true
	if spec.Enabled != nil {
		enabled = *spec.Enabled
	}
	s := &backend.Schedule{
		ID:           spec.ID,
		WorkflowName: fmt.Sprint(spec.Workflow),
		Cron:         spec.Cron,
		Interval:     spec.Interval,
		TimeZone:     spec.TimeZone,
		Enabled:      enabled,
		NextRunAt:    time.Now().UTC(),
	}
	f.schedules[spec.ID] = s
	return s, nil
}

func (f *fakeScheduler) Update(_ context.Context, spec scheduler.ScheduleSpec) (*backend.Schedule, error) {
	s, ok := f.schedules[spec.ID]
	if !ok {
		return nil, backend.ErrScheduleNotFound
	}
	s.WorkflowName = fmt.Sprint(spec.Workflow)
	s.Cron = spec.Cron
	s.Interval = spec.Interval
	s.TimeZone = spec.TimeZone
	if spec.Enabled != nil {
		s.Enabled = *spec.Enabled
	}
	f.updates++
	return s, nil
}

func (f *fakeScheduler) Delete(_ context.Context, id string) error {
	if _, ok := f.schedules[id]; !ok {
		return backend.ErrScheduleNotFound
	}
	delete(f.schedules, id)
	return nil
}

func (f *fakeScheduler) Get(_ context.Context, id string) (*backend.Schedule, error) {
	s, ok := f.schedules[id]
	if !ok {
		return nil, backend.ErrScheduleNotFound
	}
	return s, nil
}

func (f *fakeScheduler) List(context.Context) ([]*backend.Schedule, error) {
	out := make([]*backend.Schedule, 0, len(f.schedules))
	for _, s := range f.schedules {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeScheduler) ListPage(ctx context.Context, limit int, afterID string) ([]*backend.Schedule, error) {
	all, err := f.List(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })

	out := make([]*backend.Schedule, 0, limit)
	for _, s := range all {
		if afterID != "" && s.ID <= afterID {
			continue
		}
		out = append(out, s)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakeScheduler) Pause(_ context.Context, id string) error {
	s, ok := f.schedules[id]
	if !ok {
		return backend.ErrScheduleNotFound
	}
	s.Enabled = false
	return nil
}

func (f *fakeScheduler) Resume(_ context.Context, id string) error {
	s, ok := f.schedules[id]
	if !ok {
		return backend.ErrScheduleNotFound
	}
	s.Enabled = true
	return nil
}

func (f *fakeScheduler) Trigger(_ context.Context, id string) error {
	s, ok := f.schedules[id]
	if !ok {
		return backend.ErrScheduleNotFound
	}
	s.NextRunAt = time.Now().UTC()
	return nil
}

// --- tests ---

func do(mux http.Handler, method, path, body string) *httptest.ResponseRecorder {
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, path, nil)
	} else {
		r = httptest.NewRequest(method, path, bytes.NewBufferString(body))
		r.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	return rec
}

func TestDashboard_ListInstances(t *testing.T) {
	ref := &diag.WorkflowInstanceRef{
		Instance:     core.NewWorkflowInstance("i1", "e1"),
		WorkflowName: "TestWorkflow",
		State:        core.WorkflowInstanceStateActive,
	}
	mux := NewServeMux(Options{Reader: &fakeReader{instances: []*diag.WorkflowInstanceRef{ref}}, Client: &fakeControl{}})

	rec := do(mux, http.MethodGet, "/api/instances?state=active", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}

	var body struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Items) != 1 {
		t.Fatalf("items = %d, want 1", len(body.Items))
	}
	if body.Items[0]["workflow_name"] != "TestWorkflow" {
		t.Fatalf("workflow_name = %v", body.Items[0]["workflow_name"])
	}
}

func TestDashboard_ListInstancesCursor(t *testing.T) {
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	reader := &fakeReader{instances: []*diag.WorkflowInstanceRef{{
		Instance:     core.NewWorkflowInstance("i1", "e1"),
		WorkflowName: "W",
		CreatedAt:    created,
	}}}

	mux := NewServeMux(Options{Reader: reader, Client: &fakeControl{}, PageSize: 1})

	rec := do(mux, http.MethodGet, "/api/instances", "")
	require.Equal(t, http.StatusOK, rec.Code)

	var body struct {
		Next map[string]string `json:"next"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, "i1", body.Next["instance_id"])
	require.Equal(t, "e1", body.Next["execution_id"])
	require.Equal(t, created.Format(time.RFC3339Nano), body.Next["created_at"],
		"the cursor must carry the sort key so a deleted cursor row cannot break paging")

	// Passing the cursor back resumes through the cursor pager.
	rec = do(mux, http.MethodGet,
		"/api/instances?after_instance=i1&after_execution=e1&after_created_at="+created.Format(time.RFC3339Nano), "")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, reader.lastCursor)
	require.True(t, created.Equal(reader.lastCursor.CreatedAt))
	require.Equal(t, "i1", reader.lastCursor.InstanceID)
	require.Equal(t, "e1", reader.lastCursor.ExecutionID)

	// An unparseable timestamp is rejected rather than silently ignored.
	rec = do(mux, http.MethodGet, "/api/instances?after_created_at=not-a-time", "")
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestDashboard_CreateInstance(t *testing.T) {
	control := &fakeControl{}
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: control})

	rec := do(mux, http.MethodPost, "/api/instances", `{"name":"WF","input":{"a":1}}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if control.createdName != "WF" {
		t.Fatalf("created name = %q", control.createdName)
	}
	if string(control.createdInput) != `{"a":1}` {
		t.Fatalf("created input = %q", string(control.createdInput))
	}
}

func TestDashboard_ScheduleCRUD(t *testing.T) {
	sched := newFakeScheduler()
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, Scheduler: sched})

	if rec := do(mux, http.MethodPost, "/api/schedules", `{"id":"s1","workflow":"WF","cron":"0/5 * * * *"}`); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body %s", rec.Code, rec.Body.String())
	}

	if rec := do(mux, http.MethodGet, "/api/schedules", ""); rec.Code != http.StatusOK {
		t.Fatalf("list status = %d", rec.Code)
	}

	if rec := do(mux, http.MethodPut, "/api/schedules/s1", `{"workflow":"WF2","interval":"5m"}`); rec.Code != http.StatusOK {
		t.Fatalf("update status = %d, body %s", rec.Code, rec.Body.String())
	}
	if sched.updates != 1 || sched.schedules["s1"].WorkflowName != "WF2" {
		t.Fatalf("update not applied: %+v", sched.schedules["s1"])
	}

	for _, action := range []string{"pause", "resume", "trigger"} {
		if rec := do(mux, http.MethodPost, "/api/schedules/s1/"+action, ""); rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, body %s", action, rec.Code, rec.Body.String())
		}
	}

	if rec := do(mux, http.MethodDelete, "/api/schedules/s1", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d", rec.Code)
	}
	if rec := do(mux, http.MethodGet, "/api/schedules/s1", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get-after-delete status = %d", rec.Code)
	}
}

func TestDashboard_SchedulesNotConfigured(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})
	if rec := do(mux, http.MethodGet, "/api/schedules", ""); rec.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", rec.Code)
	}
}

func TestDashboard_AuthWrapsRoutes(t *testing.T) {
	mux := NewServeMux(Options{
		Reader: &fakeReader{},
		Client: &fakeControl{},
		Auth: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Key") != "ok" {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				next.ServeHTTP(w, r)
			})
		},
	})

	if rec := do(mux, http.MethodGet, "/api/stats", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", rec.Code)
	}

	r := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	r.Header.Set("X-Key", "ok")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	if rec.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestDashboard_BodyLimit(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, MaxBodyBytes: 8})
	if rec := do(mux, http.MethodPost, "/api/instances", `{"name":"WF"}`); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}

type fakeRegistry struct {
	workflows  []string
	activities []string
}

func (f *fakeRegistry) WorkflowNames() []string { return f.workflows }
func (f *fakeRegistry) ActivityNames() []string { return f.activities }

func TestDashboard_Registry(t *testing.T) {
	mux := NewServeMux(Options{
		Reader:   &fakeReader{},
		Client:   &fakeControl{},
		Registry: &fakeRegistry{workflows: []string{"WF"}, activities: []string{"Act"}},
	})

	rec := do(mux, http.MethodGet, "/api/registry", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}

	var body struct {
		Workflows  []string `json:"workflows"`
		Activities []string `json:"activities"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Workflows) != 1 || body.Workflows[0] != "WF" {
		t.Fatalf("workflows = %v", body.Workflows)
	}
	if len(body.Activities) != 1 || body.Activities[0] != "Act" {
		t.Fatalf("activities = %v", body.Activities)
	}
}

func TestDashboard_RegistryNotConfigured(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})
	if rec := do(mux, http.MethodGet, "/api/registry", ""); rec.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", rec.Code)
	}
}

func TestDashboard_ListInstancesMetadataFilter(t *testing.T) {
	reader := &fakeReader{}
	mux := NewServeMux(Options{Reader: reader, Client: &fakeControl{}})

	do(mux, http.MethodGet, "/api/instances?meta.env=sit&meta.tenant=acme", "")

	if reader.lastFilter.Metadata["env"] != "sit" || reader.lastFilter.Metadata["tenant"] != "acme" {
		t.Fatalf("metadata filter = %v", reader.lastFilter.Metadata)
	}
}

func TestDashboard_SchedulePagination(t *testing.T) {
	sched := newFakeScheduler()
	sched.schedules["s1"] = &backend.Schedule{ID: "s1"}
	sched.schedules["s2"] = &backend.Schedule{ID: "s2"}
	sched.schedules["s3"] = &backend.Schedule{ID: "s3"}

	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, Scheduler: sched})

	rec := do(mux, http.MethodGet, "/api/schedules?limit=2", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var first struct {
		Items []map[string]any `json:"items"`
		Next  string           `json:"next"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	if len(first.Items) != 2 || first.Next != "s2" {
		t.Fatalf("first page items=%d next=%q", len(first.Items), first.Next)
	}

	rec = do(mux, http.MethodGet, "/api/schedules?limit=2&after=s2", "")
	var second struct {
		Items []map[string]any `json:"items"`
		Next  string           `json:"next"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &second); err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 1 || second.Next != "" {
		t.Fatalf("second page items=%d next=%q", len(second.Items), second.Next)
	}
}

func TestDashboard_StatsCache(t *testing.T) {
	reader := &fakeReader{}
	mux := NewServeMux(Options{Reader: reader, Client: &fakeControl{}})

	for i := 0; i < 3; i++ {
		if rec := do(mux, http.MethodGet, "/api/stats", ""); rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
	}
	if reader.statsCalls != 1 {
		t.Fatalf("GetStats called %d times, want 1 (cached)", reader.statsCalls)
	}
}

func TestDashboard_ScheduleValidationError(t *testing.T) {
	sched := newFakeScheduler()
	sched.createErr = errors.New("invalid cron expression: bad")
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, Scheduler: sched})

	rec := do(mux, http.MethodPost, "/api/schedules", `{"id":"s1","workflow":"WF","cron":"bad"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "invalid cron") {
		t.Fatalf("expected validation detail, got %s", rec.Body.String())
	}
}

func TestDashboard_ScheduleInternalError(t *testing.T) {
	sched := newFakeScheduler()
	sched.createErr = errors.New("dial tcp 127.0.0.1:5432: connection refused")
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, Scheduler: sched})

	rec := do(mux, http.MethodPost, "/api/schedules", `{"id":"s1","workflow":"WF","cron":"0 0 * * *"}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "dial tcp") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}

// --- request hardening ---

func TestDashboard_StateChangingRequestsRejectCrossOrigin(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})

	req := httptest.NewRequest(http.MethodPost, "/api/instances", strings.NewReader(`{"name":"WF"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://evil.example")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin status = %d, body %s", rec.Code, rec.Body.String())
	}

	// A same-origin browser request and a request without Origin/Referer (a
	// non-browser client) both pass.
	for _, origin := range []string{"http://" + req.Host, ""} {
		req := httptest.NewRequest(http.MethodPost, "/api/instances", strings.NewReader(`{"name":"WF"}`))
		req.Header.Set("Content-Type", "application/json")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("origin %q status = %d, body %s", origin, rec.Code, rec.Body.String())
		}
	}
}

func TestDashboard_ActionGuardRejectsStateChangingRequests(t *testing.T) {
	mux := NewServeMux(Options{
		Reader: &fakeReader{},
		Client: &fakeControl{},
		ActionGuard: func(*http.Request) error {
			return errors.New("missing CSRF token")
		},
	})

	if rec := do(mux, http.MethodPost, "/api/instances", `{"name":"WF"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("guarded POST status = %d, body %s", rec.Code, rec.Body.String())
	}

	// Reads do not run the guard.
	if rec := do(mux, http.MethodGet, "/api/instances", ""); rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestDashboard_BodyMustBeJSON(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})

	req := httptest.NewRequest(http.MethodPost, "/api/instances", strings.NewReader(`{"name":"WF"}`))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestDashboard_RejectsTrailingJSON(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})

	rec := do(mux, http.MethodPost, "/api/instances", `{"name":"WF"}{"name":"WF2"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "single JSON value") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}
