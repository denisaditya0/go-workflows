package dashboard

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/backend/converter"
	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/workflow"
	"uuid"
)

func (d *dashboard) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := d.getStats(r.Context())
	if err != nil {
		d.serverError(w, r, "loading stats", err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (d *dashboard) handleListInstances(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	count := d.pageSize
	if raw := q.Get("count"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "invalid count")
			return
		}
		if n > maxPageSize {
			n = maxPageSize
		}
		count = n
	}

	filter := diag.InstanceFilter{
		Queue:        q.Get("queue"),
		WorkflowName: q.Get("name"),
	}
	for key, values := range q {
		if !strings.HasPrefix(key, "meta.") || len(values) == 0 {
			continue
		}
		if filter.Metadata == nil {
			filter.Metadata = map[string]string{}
		}
		filter.Metadata[strings.TrimPrefix(key, "meta.")] = values[0]
	}
	switch q.Get("state") {
	case "":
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
	default:
		writeError(w, http.StatusBadRequest, "invalid state")
		return
	}
	if q.Get("failed") == "true" {
		filter.FailedOnly = true
	}
	if q.Get("quarantined") == "true" {
		filter.QuarantinedOnly = true
	}

	var (
		items []*diag.WorkflowInstanceRef
		err   error
	)

	// Prefer the cursor form: it carries created_at, so paging still works when
	// the cursor row has been deleted (retention, ContinueAsNew cleanup).
	if pager, ok := d.opts.Reader.(diag.InstanceCursorPager); ok && q.Get("after_created_at") != "" {
		var createdAt time.Time
		createdAt, err = time.Parse(time.RFC3339Nano, q.Get("after_created_at"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid after_created_at")
			return
		}

		items, err = pager.GetWorkflowInstancesAfter(r.Context(), filter, &diag.InstanceCursor{
			CreatedAt:   createdAt,
			InstanceID:  q.Get("after_instance"),
			ExecutionID: q.Get("after_execution"),
		}, count)
	} else {
		items, err = d.opts.Reader.GetWorkflowInstancesFiltered(
			r.Context(), filter, q.Get("after_instance"), q.Get("after_execution"), count)
	}
	if err != nil {
		d.serverError(w, r, "listing instances", err)
		return
	}
	if items == nil {
		items = []*diag.WorkflowInstanceRef{}
	}

	resp := map[string]any{"items": items}
	if len(items) == count && len(items) > 0 {
		if last := items[len(items)-1].Instance; last != nil {
			next := map[string]string{
				"instance_id":  last.InstanceID,
				"execution_id": last.ExecutionID,
			}
			if createdAt := items[len(items)-1].CreatedAt; !createdAt.IsZero() {
				next["created_at"] = createdAt.UTC().Format(time.RFC3339Nano)
			}
			resp["next"] = next
		}
	}

	writeJSON(w, http.StatusOK, resp)
}

func (d *dashboard) handleGetInstance(w http.ResponseWriter, r *http.Request) {
	instance := instanceFromPath(r)

	ref, err := d.opts.Reader.GetWorkflowInstance(r.Context(), instance)
	if err != nil {
		d.serverError(w, r, "loading instance", err)
		return
	}
	if ref == nil {
		writeError(w, http.StatusNotFound, "instance not found")
		return
	}

	input, result, errPayload, _ := d.opts.Reader.GetWorkflowInstancePayloads(r.Context(), instance)

	resp := map[string]any{
		"instance": ref,
		"input":    rawJSON(input),
		"result":   rawJSON(result),
		"error":    rawJSON(errPayload),
	}

	if r.URL.Query().Get("history") == "true" {
		limit := d.historyLimit
		if raw := r.URL.Query().Get("history_limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n <= 0 {
				writeError(w, http.StatusBadRequest, "invalid history_limit")
				return
			}
			if n > maxHistoryLimit {
				n = maxHistoryLimit
			}
			limit = n
		}

		var after *int64
		if raw := r.URL.Query().Get("history_after"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 0 {
				writeError(w, http.StatusBadRequest, "invalid history_after")
				return
			}
			after = &n
		}

		var hist []*history.Event
		if pager, ok := d.opts.Reader.(backend.HistoryPager); ok {
			hist, err = pager.GetWorkflowInstanceHistoryPage(r.Context(), ref.Instance, after, limit)
		} else {
			hist, err = d.opts.Reader.GetWorkflowInstanceHistory(r.Context(), ref.Instance, nil)
			if err == nil && after != nil {
				filtered := make([]*history.Event, 0, len(hist))
				for _, ev := range hist {
					if ev.SequenceID > *after {
						filtered = append(filtered, ev)
					}
				}
				hist = filtered
			}
			if err == nil && len(hist) > limit {
				hist = hist[:limit]
			}
		}
		if err != nil {
			d.serverError(w, r, "loading history", err)
			return
		}
		if hist == nil {
			hist = []*history.Event{}
		}
		resp["history"] = hist
		if len(hist) == limit && len(hist) > 0 {
			resp["history_next"] = hist[len(hist)-1].SequenceID
		}
	}

	writeJSON(w, http.StatusOK, resp)
}

func (d *dashboard) handleGetTree(w http.ResponseWriter, r *http.Request) {
	tree, err := d.opts.Reader.GetWorkflowTree(r.Context(), instanceFromPath(r))
	if err != nil {
		d.serverError(w, r, "loading tree", err)
		return
	}
	if tree == nil {
		writeError(w, http.StatusNotFound, "instance not found")
		return
	}
	writeJSON(w, http.StatusOK, tree)
}

func (d *dashboard) handleCreateInstance(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name       string          `json:"name"`
		InstanceID string          `json:"instance_id"`
		Queue      string          `json:"queue"`
		Input      json.RawMessage `json:"input"`
	}
	if !d.decode(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	if req.InstanceID == "" {
		req.InstanceID = uuid.New().String()
	}

	var inputs []payload.Payload
	if len(req.Input) > 0 {
		inputs = []payload.Payload{payload.Payload(req.Input)}
	}

	instance, err := d.opts.Client.CreateWorkflowInstanceWithInputs(
		r.Context(),
		client.WorkflowInstanceOptions{Queue: workflow.Queue(req.Queue), InstanceID: req.InstanceID},
		req.Name,
		inputs,
	)
	if err != nil {
		if errors.Is(err, backend.ErrInstanceAlreadyExists) {
			writeError(w, http.StatusConflict, backend.ErrInstanceAlreadyExists.Error())
			return
		}
		if isClientInputError(err) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		d.serverError(w, r, "creating workflow instance", err)
		return
	}

	writeJSON(w, http.StatusCreated, instance)
}

// isClientInputError reports whether err is a request-validation error whose
// message is safe to return to the client (it is built from the caller's own
// input plus fixed text), as opposed to an internal backend or propagator error.
func isClientInputError(err error) bool {
	if errors.Is(err, core.ErrWorkflowNameTooLong) ||
		errors.Is(err, core.ErrInstanceIDTooLong) ||
		errors.Is(err, converter.ErrPayloadTooLarge) {
		return true
	}
	// core.ValidQueue errors are wrapped by the client as
	// `invalid queue %q: ...`; the message only reflects the caller's input.
	return strings.HasPrefix(err.Error(), "invalid queue ")
}

func (d *dashboard) handleSignal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	}
	if !d.decode(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}

	var arg any
	if len(req.Input) > 0 {
		arg = req.Input
	}

	if err := d.opts.Client.SignalWorkflow(r.Context(), r.PathValue("instanceID"), req.Name, arg); err != nil {
		if errors.Is(err, backend.ErrInstanceNotFound) {
			writeError(w, http.StatusNotFound, backend.ErrInstanceNotFound.Error())
			return
		}
		d.serverError(w, r, "signaling workflow", err)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (d *dashboard) handleCancel(w http.ResponseWriter, r *http.Request) {
	if err := d.opts.Client.CancelWorkflowInstance(r.Context(), instanceFromPath(r)); err != nil {
		if errors.Is(err, backend.ErrInstanceNotFound) {
			writeError(w, http.StatusNotFound, backend.ErrInstanceNotFound.Error())
			return
		}
		d.serverError(w, r, "canceling workflow", err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (d *dashboard) handleTerminate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Reason string `json:"reason"`
	}
	if !d.decodeOptional(w, r, &req) {
		return
	}

	err := d.opts.Client.TerminateWorkflowInstance(r.Context(), instanceFromPath(r), req.Reason)
	if err != nil {
		var notSupported backend.ErrNotSupported
		if errors.As(err, &notSupported) {
			writeError(w, http.StatusNotImplemented, notSupported.Error())
			return
		}
		if errors.Is(err, backend.ErrInstanceNotFound) {
			writeError(w, http.StatusNotFound, backend.ErrInstanceNotFound.Error())
			return
		}
		d.serverError(w, r, "terminating workflow", err)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (d *dashboard) handleRemove(w http.ResponseWriter, r *http.Request) {
	if err := d.opts.Client.RemoveWorkflowInstance(r.Context(), instanceFromPath(r)); err != nil {
		if errors.Is(err, backend.ErrInstanceNotFound) {
			writeError(w, http.StatusNotFound, backend.ErrInstanceNotFound.Error())
			return
		}
		d.serverError(w, r, "removing workflow", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
