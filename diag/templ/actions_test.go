package templ

import (
	"net/http"
	"net/http/httptest"
	"testing"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_InstanceActions(t *testing.T) {
	f := &fakeDiagBackend{MockBackend: &mockbackend.MockBackend{}}
	f.On("CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	f.On("RemoveWorkflowInstance", mock.Anything, mock.Anything).Return(nil)

	mux := NewServeMux(f)

	do := func(method, path string, origin string) int {
		req := httptest.NewRequest(method, path, nil)
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	const origin = "http://example.com"

	require.Equal(t, http.StatusSeeOther, do(http.MethodPost, "/id/exec/cancel", origin))
	f.AssertCalled(t, "CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything)

	// The fake does not implement engine.WorkflowTerminator.
	require.Equal(t, http.StatusNotImplemented, do(http.MethodPost, "/id/exec/terminate", origin))

	require.Equal(t, http.StatusSeeOther, do(http.MethodPost, "/id/exec/remove", origin))
	f.AssertCalled(t, "RemoveWorkflowInstance", mock.Anything, mock.Anything)

	// Actions require POST.
	require.Equal(t, http.StatusMethodNotAllowed, do(http.MethodGet, "/id/exec/cancel", origin))

	// Cross-origin (or missing Origin/Referer) actions are rejected.
	require.Equal(t, http.StatusForbidden, do(http.MethodPost, "/id/exec/cancel", "http://evil.example"))
	require.Equal(t, http.StatusForbidden, do(http.MethodPost, "/id/exec/cancel", ""))
}

func Test_InstanceActions_ActionGuard(t *testing.T) {
	f := &fakeDiagBackend{MockBackend: &mockbackend.MockBackend{}}

	mux := NewServeMuxWithOptions(f, Options{
		ActionGuard: func(*http.Request) error { return assert.AnError },
	})

	req := httptest.NewRequest(http.MethodPost, "/id/exec/cancel", nil)
	req.Header.Set("Origin", "http://example.com")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	require.Equal(t, http.StatusForbidden, rec.Code)
}
