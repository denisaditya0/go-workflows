package dashboard

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// queueRateLimitRequest is the JSON body for setting a queue's activity rate limit.
type queueRateLimitRequest struct {
	PerSecond float64 `json:"per_second"`
	Burst     int     `json:"burst"`
}

type queueRateLimitResponse struct {
	PerSecond float64 `json:"per_second"`
	Burst     int     `json:"burst"`
}

// queueStateResponse is returned by the queue routes.
type queueStateResponse struct {
	Queue     string                  `json:"queue"`
	Paused    bool                    `json:"paused"`
	RateLimit *queueRateLimitResponse `json:"rate_limit,omitempty"`
}

func (d *dashboard) requireQueueControl(w http.ResponseWriter) bool {
	if d.opts.QueueControl == nil {
		writeError(w, http.StatusNotImplemented, "queue control is not configured")
		return false
	}
	return true
}

func queueFromPath(r *http.Request) (workflow.Queue, error) {
	q := workflow.Queue(r.PathValue("queue"))
	if err := core.ValidQueue(q); err != nil {
		return "", fmt.Errorf("invalid queue %q: %w", q, err)
	}
	return q, nil
}

func (d *dashboard) queueState(w http.ResponseWriter, q workflow.Queue) {
	resp := queueStateResponse{
		Queue:  string(q),
		Paused: d.opts.QueueControl.IsQueuePaused(q),
	}
	if rl, ok := d.opts.QueueControl.ActivityRateLimit(q); ok {
		resp.RateLimit = &queueRateLimitResponse{PerSecond: rl.PerSecond, Burst: rl.Burst}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (d *dashboard) writeQueueControlError(w http.ResponseWriter, r *http.Request, err error) {
	msg := err.Error()
	if strings.Contains(msg, "invalid queue") || strings.Contains(msg, "unknown queue") || strings.Contains(msg, "no activity worker") {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	d.serverError(w, r, "queue control failed", err)
}

func (d *dashboard) handleGetQueue(w http.ResponseWriter, r *http.Request) {
	if !d.requireQueueControl(w) {
		return
	}

	q, err := queueFromPath(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	d.queueState(w, q)
}

func (d *dashboard) handlePauseQueue(w http.ResponseWriter, r *http.Request) {
	if !d.requireQueueControl(w) {
		return
	}

	q, err := queueFromPath(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := d.opts.QueueControl.PauseQueue(q); err != nil {
		d.writeQueueControlError(w, r, err)
		return
	}

	d.queueState(w, q)
}

func (d *dashboard) handleResumeQueue(w http.ResponseWriter, r *http.Request) {
	if !d.requireQueueControl(w) {
		return
	}

	q, err := queueFromPath(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := d.opts.QueueControl.ResumeQueue(q); err != nil {
		d.writeQueueControlError(w, r, err)
		return
	}

	d.queueState(w, q)
}

func (d *dashboard) handleSetQueueRateLimit(w http.ResponseWriter, r *http.Request) {
	if !d.requireQueueControl(w) {
		return
	}

	q, err := queueFromPath(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	var req queueRateLimitRequest
	if !d.decode(w, r, &req) {
		return
	}

	if req.PerSecond <= 0 {
		writeError(w, http.StatusBadRequest, "per_second must be positive")
		return
	}
	if req.Burst < 0 {
		writeError(w, http.StatusBadRequest, "burst must not be negative")
		return
	}

	if err := d.opts.QueueControl.SetActivityRateLimit(q, client.QueueRateLimit{
		PerSecond: req.PerSecond,
		Burst:     req.Burst,
	}); err != nil {
		d.writeQueueControlError(w, r, err)
		return
	}

	d.queueState(w, q)
}

func (d *dashboard) handleClearQueueRateLimit(w http.ResponseWriter, r *http.Request) {
	if !d.requireQueueControl(w) {
		return
	}

	q, err := queueFromPath(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := d.opts.QueueControl.ClearActivityRateLimit(q); err != nil {
		d.writeQueueControlError(w, r, err)
		return
	}

	d.queueState(w, q)
}
