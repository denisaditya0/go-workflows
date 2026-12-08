package diag

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/denisaditya0/go-workflows/core"
)

func clampHistoryLimit(raw string) int {
	if raw == "" {
		return 500
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 500
	}
	if n > 5000 {
		return 5000
	}
	return n
}

// NewServeMux returns an *http.ServeMux that serves the diagnostics JSON API under
// /api/. It does not serve a UI; use diag/templ.NewServeMux for the
// server-rendered diagnostics UI.
func NewServeMux(backend Backend) *http.ServeMux {
	mux := http.NewServeMux()

	// API
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		// Only support GET requests
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		relativeURL := strings.TrimPrefix(r.URL.Path, "/api/")

		// /api/stats
		if relativeURL == "stats" {
			stats, err := backend.GetStats(r.Context())
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			w.Header().Add("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(stats); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			return
		}

		// /api/
		if relativeURL == "" {
			// Index
			query := r.URL.Query()

			count := 25
			countStr := query.Get("count")
			if countStr != "" {
				var err error
				count, err = strconv.Atoi(countStr)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
			}
			count = ClampPageSize(count, 25)
			after := query.Get("after")
			segments := strings.Split(after, ":")
			var afterInstanceID, afterExecutionID string
			if len(segments) == 2 {
				afterInstanceID = segments[0]
				afterExecutionID = segments[1]
			}

			instances, err := backend.GetWorkflowInstances(r.Context(), afterInstanceID, afterExecutionID, count)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			w.Header().Add("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(instances); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			return
		}

		segments := strings.Split(relativeURL, "/")

		// /api/{instanceID}/{executionID}
		if len(segments) == 2 {
			instanceID := segments[0]
			executionID := segments[1]
			instance := core.NewWorkflowInstance(instanceID, executionID)

			instanceRef, err := backend.GetWorkflowInstance(r.Context(), instance)
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			if instanceRef == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			historyLimit := clampHistoryLimit(r.URL.Query().Get("limit"))
			var after *int64
			if raw := r.URL.Query().Get("after"); raw != "" {
				n, err := strconv.ParseInt(raw, 10, 64)
				if err != nil || n < 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				after = &n
			}

			history, err := HistoryPage(r.Context(), backend, instanceRef.Instance, after, historyLimit)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			newHistory := make([]*Event, 0)
			for _, event := range history {
				newHistory = append(newHistory, &Event{
					ID:              event.ID,
					SequenceID:      event.SequenceID,
					Type:            event.Type.String(),
					Timestamp:       event.Timestamp,
					ScheduleEventID: event.ScheduleEventID,
					Attributes:      event.Attributes,
					VisibleAt:       event.VisibleAt,
				})
			}

			result := &WorkflowInstanceInfo{
				WorkflowInstanceRef: instanceRef,
				History:             newHistory,
			}
			if historyLimit > 0 && len(history) == historyLimit {
				result.HistoryNext = history[len(history)-1].SequenceID
			}

			w.Header().Add("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(result); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			return
		}

		// /api/{instanceID}/{executionID}/tree
		if len(segments) == 3 {
			instanceID := segments[0]
			executionID := segments[1]
			op := segments[2]
			if op != "tree" {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			tree, err := backend.GetWorkflowTree(r.Context(), core.NewWorkflowInstance(instanceID, executionID))
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			if tree == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			w.Header().Add("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(tree); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			return
		}
	})

	return mux
}
