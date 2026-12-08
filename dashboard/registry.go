package dashboard

import "net/http"

// Registry lists the workflow and activity names registered in this process. It
// is satisfied by *registry.Registry, exposed via worker.Registry().
type Registry interface {
	WorkflowNames() []string
	ActivityNames() []string
}

// handleRegistry returns the registered names. It is in-process only: a separate
// dashboard process cannot introspect a remote worker's registry.
func (d *dashboard) handleRegistry(w http.ResponseWriter, r *http.Request) {
	if d.opts.Registry == nil {
		writeError(w, http.StatusNotImplemented, "registry is not configured")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"workflows":  d.opts.Registry.WorkflowNames(),
		"activities": d.opts.Registry.ActivityNames(),
	})
}
