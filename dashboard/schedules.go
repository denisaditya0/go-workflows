package dashboard

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/workflow"
)

// scheduleRequest is the JSON shape for creating or updating a schedule. Args are
// raw JSON values, passed through to the workflow as-is.
type scheduleRequest struct {
	ID       string            `json:"id,omitempty"`
	Workflow string            `json:"workflow"`
	Queue    string            `json:"queue,omitempty"`
	Args     []json.RawMessage `json:"args,omitempty"`
	Cron     string            `json:"cron,omitempty"`
	Interval string            `json:"interval,omitempty"`
	TimeZone string            `json:"timezone,omitempty"`
	StartAt  *time.Time        `json:"start_at,omitempty"`
	EndAt    *time.Time        `json:"end_at,omitempty"`
	Enabled  *bool             `json:"enabled,omitempty"`
	Overlap  string            `json:"overlap,omitempty"` // skip | allow
	Catchup  string            `json:"catchup,omitempty"` // none | all
}

func (r scheduleRequest) toSpec(id string) (scheduler.ScheduleSpec, error) {
	if r.Workflow == "" {
		return scheduler.ScheduleSpec{}, errors.New("workflow is required")
	}

	spec := scheduler.ScheduleSpec{
		ID:       id,
		Workflow: r.Workflow,
		Queue:    workflow.Queue(r.Queue),
		Cron:     r.Cron,
		TimeZone: r.TimeZone,
		StartAt:  r.StartAt,
		EndAt:    r.EndAt,
		Enabled:  r.Enabled,
	}

	if r.Interval != "" {
		d, err := time.ParseDuration(r.Interval)
		if err != nil {
			return scheduler.ScheduleSpec{}, fmt.Errorf("invalid interval: %w", err)
		}
		spec.Interval = d
	}

	for _, a := range r.Args {
		spec.Args = append(spec.Args, a)
	}

	switch strings.ToLower(r.Overlap) {
	case "", "skip":
		spec.Overlap = backend.ScheduleOverlapSkip
	case "allow":
		spec.Overlap = backend.ScheduleOverlapAllow
	default:
		return scheduler.ScheduleSpec{}, fmt.Errorf("invalid overlap %q (want skip|allow)", r.Overlap)
	}

	switch strings.ToLower(r.Catchup) {
	case "", "none":
		spec.Catchup = backend.ScheduleCatchupNone
	case "all":
		spec.Catchup = backend.ScheduleCatchupAll
	default:
		return scheduler.ScheduleSpec{}, fmt.Errorf("invalid catchup %q (want none|all)", r.Catchup)
	}

	return spec, nil
}

func (d *dashboard) requireScheduler(w http.ResponseWriter) bool {
	if d.opts.Scheduler == nil {
		writeError(w, http.StatusNotImplemented, "scheduler is not configured")
		return false
	}
	return true
}

func (d *dashboard) writeScheduleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, backend.ErrScheduleNotFound):
		writeError(w, http.StatusNotFound, backend.ErrScheduleNotFound.Error())
	case errors.Is(err, backend.ErrScheduleStale):
		writeError(w, http.StatusConflict, backend.ErrScheduleStale.Error())
	case strings.Contains(err.Error(), "already exists"):
		writeError(w, http.StatusConflict, "schedule already exists")
	case isScheduleValidationError(err):
		// Validation messages are built from the caller's input plus fixed
		// markers (see isScheduleValidationError), so they are safe to echo.
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		d.logger.Error("schedule operation failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// isScheduleValidationError reports whether err is a user-facing validation error
// (400) rather than an internal one (500).
func isScheduleValidationError(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{
		"schedule id",
		"workflow name",
		"workflow must be set",
		"endat must not",
		"invalid queue",
		"exactly one of cron",
		"invalid cron expression",
		"invalid timezone",
		"no occurrence within",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func (d *dashboard) handleListSchedules(w http.ResponseWriter, r *http.Request) {
	if !d.requireScheduler(w) {
		return
	}

	q := r.URL.Query()

	limit := d.pageSize
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		if n > maxPageSize {
			n = maxPageSize
		}
		limit = n
	}

	schedules, err := d.opts.Scheduler.ListPage(r.Context(), limit, q.Get("after"))
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}
	if schedules == nil {
		schedules = []*backend.Schedule{}
	}

	resp := map[string]any{"items": schedules}
	if len(schedules) == limit && len(schedules) > 0 {
		resp["next"] = schedules[len(schedules)-1].ID
	}

	writeJSON(w, http.StatusOK, resp)
}

func (d *dashboard) handleCreateSchedule(w http.ResponseWriter, r *http.Request) {
	if !d.requireScheduler(w) {
		return
	}

	var req scheduleRequest
	if !d.decode(w, r, &req) {
		return
	}
	if req.ID == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}

	spec, err := req.toSpec(req.ID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	schedule, err := d.opts.Scheduler.Create(r.Context(), spec)
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, schedule)
}

func (d *dashboard) handleGetSchedule(w http.ResponseWriter, r *http.Request) {
	if !d.requireScheduler(w) {
		return
	}

	schedule, err := d.opts.Scheduler.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, schedule)
}

func (d *dashboard) handleUpdateSchedule(w http.ResponseWriter, r *http.Request) {
	if !d.requireScheduler(w) {
		return
	}

	id := r.PathValue("id")

	var req scheduleRequest
	if !d.decode(w, r, &req) {
		return
	}
	if req.ID != "" && req.ID != id {
		writeError(w, http.StatusBadRequest, "body id must match path id")
		return
	}

	spec, err := req.toSpec(id)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	schedule, err := d.opts.Scheduler.Update(r.Context(), spec)
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, schedule)
}

func (d *dashboard) handleDeleteSchedule(w http.ResponseWriter, r *http.Request) {
	if !d.requireScheduler(w) {
		return
	}

	if err := d.opts.Scheduler.Delete(r.Context(), r.PathValue("id")); err != nil {
		d.writeScheduleError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (d *dashboard) handlePauseSchedule(w http.ResponseWriter, r *http.Request) {
	d.handleScheduleAction(w, r, "pause")
}

func (d *dashboard) handleResumeSchedule(w http.ResponseWriter, r *http.Request) {
	d.handleScheduleAction(w, r, "resume")
}

func (d *dashboard) handleTriggerSchedule(w http.ResponseWriter, r *http.Request) {
	d.handleScheduleAction(w, r, "trigger")
}

func (d *dashboard) handleScheduleAction(w http.ResponseWriter, r *http.Request, action string) {
	if !d.requireScheduler(w) {
		return
	}

	id := r.PathValue("id")

	var err error
	switch action {
	case "pause":
		err = d.opts.Scheduler.Pause(r.Context(), id)
	case "resume":
		err = d.opts.Scheduler.Resume(r.Context(), id)
	case "trigger":
		err = d.opts.Scheduler.Trigger(r.Context(), id)
	default:
		writeError(w, http.StatusInternalServerError, "unknown schedule action")
		return
	}
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}

	schedule, err := d.opts.Scheduler.Get(r.Context(), id)
	if err != nil {
		d.writeScheduleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, schedule)
}
