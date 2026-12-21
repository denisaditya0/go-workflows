package dashboard

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

type fakeQueueControl struct {
	paused map[workflow.Queue]bool
	limits map[workflow.Queue]client.QueueRateLimit
}

func newFakeQueueControl() *fakeQueueControl {
	return &fakeQueueControl{
		paused: map[workflow.Queue]bool{},
		limits: map[workflow.Queue]client.QueueRateLimit{},
	}
}

func (f *fakeQueueControl) PauseQueue(q workflow.Queue) error {
	f.paused[q] = true
	return nil
}

func (f *fakeQueueControl) ResumeQueue(q workflow.Queue) error {
	delete(f.paused, q)
	return nil
}

func (f *fakeQueueControl) IsQueuePaused(q workflow.Queue) bool {
	return f.paused[q]
}

func (f *fakeQueueControl) SetActivityRateLimit(q workflow.Queue, limit client.QueueRateLimit) error {
	f.limits[q] = limit
	return nil
}

func (f *fakeQueueControl) ClearActivityRateLimit(q workflow.Queue) error {
	delete(f.limits, q)
	return nil
}

func (f *fakeQueueControl) ActivityRateLimit(q workflow.Queue) (client.QueueRateLimit, bool) {
	rl, ok := f.limits[q]
	return rl, ok
}

type queueStateBody struct {
	Queue     string `json:"queue"`
	Paused    bool   `json:"paused"`
	RateLimit *struct {
		PerSecond float64 `json:"per_second"`
		Burst     int     `json:"burst"`
	} `json:"rate_limit"`
}

func doQueueRequest(t *testing.T, mux *http.ServeMux, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestQueueRoutes_Return501WhenNotConfigured(t *testing.T) {
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}})

	cases := []struct{ method, path, body string }{
		{http.MethodGet, "/api/queues/email", ""},
		{http.MethodPost, "/api/queues/email/pause", ""},
		{http.MethodPost, "/api/queues/email/resume", ""},
		{http.MethodPut, "/api/queues/email/rate-limit", `{"per_second":1}`},
		{http.MethodDelete, "/api/queues/email/rate-limit", ""},
	}
	for _, tc := range cases {
		rec := doQueueRequest(t, mux, tc.method, tc.path, tc.body)
		require.Equal(t, http.StatusNotImplemented, rec.Code, "%s %s", tc.method, tc.path)
	}
}

func TestQueueRoutes_PauseResumeAndRateLimit(t *testing.T) {
	qc := newFakeQueueControl()
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, QueueControl: qc})

	decode := func(rec *httptest.ResponseRecorder) queueStateBody {
		t.Helper()
		var state queueStateBody
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &state))
		return state
	}

	rec := doQueueRequest(t, mux, http.MethodPost, "/api/queues/email/pause", "")
	require.Equal(t, http.StatusOK, rec.Code)
	state := decode(rec)
	require.Equal(t, "email", state.Queue)
	require.True(t, state.Paused)
	require.True(t, qc.IsQueuePaused("email"))

	rec = doQueueRequest(t, mux, http.MethodPost, "/api/queues/email/resume", "")
	require.Equal(t, http.StatusOK, rec.Code)
	state = decode(rec)
	require.False(t, state.Paused)
	require.False(t, qc.IsQueuePaused("email"))

	rec = doQueueRequest(t, mux, http.MethodPut, "/api/queues/email/rate-limit", `{"per_second":5,"burst":2}`)
	require.Equal(t, http.StatusOK, rec.Code)
	state = decode(rec)
	require.NotNil(t, state.RateLimit)
	require.InDelta(t, 5.0, state.RateLimit.PerSecond, 1e-9)
	require.Equal(t, 2, state.RateLimit.Burst)

	rec = doQueueRequest(t, mux, http.MethodGet, "/api/queues/email", "")
	require.Equal(t, http.StatusOK, rec.Code)
	state = decode(rec)
	require.NotNil(t, state.RateLimit)
	require.InDelta(t, 5.0, state.RateLimit.PerSecond, 1e-9)

	rec = doQueueRequest(t, mux, http.MethodDelete, "/api/queues/email/rate-limit", "")
	require.Equal(t, http.StatusOK, rec.Code)
	state = decode(rec)
	require.Nil(t, state.RateLimit)
	_, ok := qc.ActivityRateLimit("email")
	require.False(t, ok)
}

func TestQueueRoutes_Validation(t *testing.T) {
	qc := newFakeQueueControl()
	mux := NewServeMux(Options{Reader: &fakeReader{}, Client: &fakeControl{}, QueueControl: qc})

	rec := doQueueRequest(t, mux, http.MethodPost, "/api/queues/x/pause", "")
	require.Equal(t, http.StatusBadRequest, rec.Code)

	rec = doQueueRequest(t, mux, http.MethodPut, "/api/queues/email/rate-limit", `{"per_second":0}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	rec = doQueueRequest(t, mux, http.MethodPut, "/api/queues/email/rate-limit", `{"per_second":1,"burst":-1}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	rec = doQueueRequest(t, mux, http.MethodPut, "/api/queues/email/rate-limit", `{"unknown":1}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}
