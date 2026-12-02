package templ

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_InstanceActions(t *testing.T) {
	f := &fakeDiagBackend{MockBackend: &backend.MockBackend{}}
	f.On("CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	f.On("RemoveWorkflowInstance", mock.Anything, mock.Anything).Return(nil)

	mux := NewServeMux(f)

	do := func(method, path string) int {
		req := httptest.NewRequest(method, path, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	require.Equal(t, http.StatusSeeOther, do(http.MethodPost, "/id/exec/cancel"))
	f.AssertCalled(t, "CancelWorkflowInstance", mock.Anything, mock.Anything, mock.Anything)

	// The fake does not implement backend.WorkflowTerminator.
	require.Equal(t, http.StatusNotImplemented, do(http.MethodPost, "/id/exec/terminate"))

	require.Equal(t, http.StatusSeeOther, do(http.MethodPost, "/id/exec/remove"))
	f.AssertCalled(t, "RemoveWorkflowInstance", mock.Anything, mock.Anything)

	// Actions require POST.
	require.Equal(t, http.StatusMethodNotAllowed, do(http.MethodGet, "/id/exec/cancel"))
}
