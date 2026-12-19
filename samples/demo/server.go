package main

import (
	"context"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/dashboard"
	"github.com/denisaditya0/go-workflows/diag"
	diagtempl "github.com/denisaditya0/go-workflows/diag/templ"
	"github.com/denisaditya0/go-workflows/scheduler"
	"github.com/denisaditya0/go-workflows/worker"
	"github.com/denisaditya0/go-workflows/workflow"
)

// demo holds the dependencies the landing page and its action endpoints need.
type demo struct {
	b      backend.Backend
	db     diag.Backend
	c      *client.Client
	w      *worker.Worker
	sched  *scheduler.Scheduler
	logger *slog.Logger
}

// mux builds the single-port demo server:
//
//	/            landing page
//	/diag/       server-rendered diagnostics UI
//	/dashboard/  JSON control plane
//	/run etc.    state-changing demo actions
func (d *demo) mux() http.Handler {
	mux := http.NewServeMux()

	mux.Handle("/diag/", http.StripPrefix("/diag", diagtempl.NewServeMux(d.db)))
	mux.Handle("/dashboard/", http.StripPrefix("/dashboard", dashboard.NewServeMux(dashboard.Options{
		Reader:       d.db,
		Client:       d.c,
		Scheduler:    d.sched,
		QueueControl: d.w,
		Registry:     d.w.Registry(),
	})))

	// {$} matches only the exact root path, so it does not conflict with the
	// method-agnostic /diag/ and /dashboard/ prefix handlers.
	mux.HandleFunc("GET /{$}", d.handleHome)

	mux.HandleFunc("POST /run", d.handleRun)
	mux.HandleFunc("POST /signal", d.handleSignal)

	mux.HandleFunc("POST /queue/pause", d.handleQueuePause)
	mux.HandleFunc("POST /queue/resume", d.handleQueueResume)
	mux.HandleFunc("POST /queue/rate-limit", d.handleQueueRateLimit)
	mux.HandleFunc("POST /queue/clear-rate-limit", d.handleQueueClearRateLimit)

	mux.HandleFunc("POST /schedule/create", d.handleScheduleCreate)
	mux.HandleFunc("POST /schedule/pause", d.handleScheduleAction("pause"))
	mux.HandleFunc("POST /schedule/resume", d.handleScheduleAction("resume"))
	mux.HandleFunc("POST /schedule/trigger", d.handleScheduleAction("trigger"))
	mux.HandleFunc("POST /schedule/delete", d.handleScheduleAction("delete"))

	return mux
}

// ---- View models ----

type queueView struct {
	Name            string
	Paused          bool
	RateLimit       string
	PendingWorkflow int64
	PendingActivity int64
}

type scenarioView struct {
	Name        string
	Description string
}

type featureView struct {
	Name   string
	Detail string
	Link   string
	Label  string
}

type createdView struct {
	Scenario    string
	InstanceID  string
	ExecutionID string
}

type pageData struct {
	Stats           *backend.Stats
	Queues          []queueView
	Schedules       []*backend.Schedule
	SignalInstances []*diag.WorkflowInstanceRef
	Workflows       []string
	Activities      []string
	Scenarios       []scenarioView
	Features        []featureView
	Created         *createdView
	Flash           string
	Error           string
}

// ---- Landing page ----

func (d *demo) handleHome(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	data := d.pageData(r.Context())
	q := r.URL.Query()
	data.Flash = q.Get("flash")
	data.Error = q.Get("error")
	if id := q.Get("created"); id != "" {
		data.Created = &createdView{
			Scenario:    q.Get("scenario"),
			InstanceID:  id,
			ExecutionID: q.Get("exec"),
		}
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := homeTmpl.Execute(w, data); err != nil {
		d.logger.Error("rendering home page", "error", err)
	}
}

func (d *demo) pageData(ctx context.Context) pageData {
	data := pageData{
		Scenarios: scenarioList(),
		Features:  featureList(),
	}

	if stats, err := d.b.GetStats(ctx); err == nil {
		data.Stats = stats
	} else {
		d.logger.Debug("loading stats", "error", err)
	}

	active := core.WorkflowInstanceStateActive
	if instances, err := d.db.GetWorkflowInstancesFiltered(ctx, diag.InstanceFilter{
		State:        &active,
		WorkflowName: "SignalWorkflow",
	}, "", "", 20); err == nil {
		data.SignalInstances = instances
	} else {
		d.logger.Debug("loading signal instances", "error", err)
	}

	if schedules, err := d.sched.List(ctx); err == nil {
		data.Schedules = schedules
	} else {
		d.logger.Debug("loading schedules", "error", err)
	}

	for _, q := range []workflow.Queue{workflow.QueueDefault, demoQueue, pausedQueue, rateLimitedQueue} {
		qv := queueView{
			Name:   string(q),
			Paused: d.w.IsQueuePaused(q),
		}
		if rl, ok := d.w.ActivityRateLimit(q); ok {
			qv.RateLimit = fmt.Sprintf("%.1f/s, burst %d", rl.PerSecond, rl.Burst)
		}
		if data.Stats != nil {
			qv.PendingWorkflow = data.Stats.PendingWorkflowTasks[q]
			qv.PendingActivity = data.Stats.PendingActivityTasks[q]
		}
		data.Queues = append(data.Queues, qv)
	}

	data.Workflows = d.w.Registry().WorkflowNames()
	data.Activities = d.w.Registry().ActivityNames()

	return data
}

// ---- Scenario actions ----

func (d *demo) handleRun(w http.ResponseWriter, r *http.Request) {
	scenario := r.FormValue("scenario")

	instance, err := d.runScenario(r.Context(), scenario, "")
	if err != nil {
		redirectError(w, r, err)
		return
	}

	redirectCreated(w, r, scenario, instance)
}

// seedAll creates a fixed set of instances covering the interesting states:
// completed, failed, continued-as-new, active, waiting for a signal, queued on a
// paused queue, and chained.
func (d *demo) seedAll(ctx context.Context) {
	seeds := []struct {
		scenario string
		id       string
	}{
		{"hello", "demo-hello"},
		{"tree", "demo-tree"},
		{"parallel", "demo-parallel"},
		{"timer", "demo-timer"},
		{"signal", "demo-signal"},
		{"long", "demo-long"},
		{"continue", "demo-continue"},
		{"retry", "demo-retry"},
		{"error", "demo-error"},
		{"panic", "demo-panic"},
		{"complex", "demo-complex"},
		{"info", "demo-info"},
		{"queue", "demo-queue-run"},
		{"rate-limit", "demo-rate-limit"},
		{"paused", "demo-paused-run"},
		{"chain", "demo-chain-source"},
		{"terminated", "demo-terminated"},
	}

	for _, s := range seeds {
		if _, err := d.runScenario(ctx, s.scenario, s.id); err != nil {
			d.logger.Warn("seeding scenario failed", "scenario", s.scenario, "error", err)
		}
	}
}

// runScenario creates one instance for the named scenario. instanceID is empty
// for interactive runs (a random ID is generated) and fixed when seeding.
func (d *demo) runScenario(ctx context.Context, scenario, instanceID string) (*workflow.Instance, error) {
	if instanceID == "" {
		instanceID = uuid.New().String()
	}

	opts := client.WorkflowInstanceOptions{InstanceID: instanceID}

	switch scenario {
	case "hello":
		return d.c.CreateWorkflowInstance(ctx, opts, HelloWorkflow, "demo", 41)

	case "tree":
		return d.c.CreateWorkflowInstance(ctx, opts, TreeWorkflow, 3)

	case "parallel":
		return d.c.CreateWorkflowInstance(ctx, opts, ParallelWorkflow, 4)

	case "timer":
		return d.c.CreateWorkflowInstance(ctx, opts, TimerWorkflow, 3*time.Second)

	case "signal":
		return d.c.CreateWorkflowInstance(ctx, opts, SignalWorkflow)

	case "long":
		return d.c.CreateWorkflowInstance(ctx, opts, LongRunningWorkflow, time.Hour)

	case "continue":
		return d.c.CreateWorkflowInstance(ctx, opts, ContinueWorkflow, 0, 3)

	case "retry":
		return d.c.CreateWorkflowInstance(ctx, opts, RetryWorkflow, "retry-"+instanceID)

	case "error":
		return d.c.CreateWorkflowInstance(ctx, opts, FailWorkflow)

	case "panic":
		return d.c.CreateWorkflowInstance(ctx, opts, PanicWorkflow)

	case "complex":
		in := ComplexInput{
			Name: "Ada",
			Age:  35,
			Tags: []string{"demo", "workflow", "postgres"},
		}
		in.Nested.Enabled = true
		in.Nested.Weight = 2.5
		return d.c.CreateWorkflowInstance(ctx, opts, ComplexWorkflow, in)

	case "info":
		return d.c.CreateWorkflowInstance(ctx, opts, InfoWorkflow)

	case "queue":
		opts.Queue = demoQueue
		return d.c.CreateWorkflowInstance(ctx, opts, QueueWorkflow, "custom queue")

	case "rate-limit":
		return d.c.CreateWorkflowInstance(ctx, opts, RateLimitedWorkflow, 8)

	case "paused":
		opts.Queue = pausedQueue
		return d.c.CreateWorkflowInstance(ctx, opts, QueueWorkflow, "paused queue")

	case "chain":
		return d.c.CreateWorkflowInstance(ctx, opts, ChainPrepare, "demo-order")

	case "terminated":
		instance, err := d.c.CreateWorkflowInstance(ctx, opts, LongRunningWorkflow, time.Hour)
		if err != nil {
			return nil, err
		}
		if err := d.c.TerminateWorkflowInstance(ctx, instance, "demo: terminated from seed"); err != nil {
			return instance, err
		}
		return instance, nil
	}

	return nil, fmt.Errorf("unknown scenario %q", scenario)
}

func (d *demo) handleSignal(w http.ResponseWriter, r *http.Request) {
	instanceID := strings.TrimSpace(r.FormValue("instance"))
	name := strings.TrimSpace(r.FormValue("name"))
	payload := r.FormValue("payload")

	if instanceID == "" || name == "" {
		redirectError(w, r, errors.New("instance and signal name are required"))
		return
	}

	if err := d.c.SignalWorkflow(r.Context(), instanceID, name, payload); err != nil {
		redirectError(w, r, err)
		return
	}

	redirectFlash(w, r, fmt.Sprintf("Sent signal %q to %s", name, instanceID))
}

// ---- Queue controls ----

func (d *demo) handleQueuePause(w http.ResponseWriter, r *http.Request) {
	d.handleQueueAction(w, r, "pause")
}

func (d *demo) handleQueueResume(w http.ResponseWriter, r *http.Request) {
	d.handleQueueAction(w, r, "resume")
}

func (d *demo) handleQueueAction(w http.ResponseWriter, r *http.Request, action string) {
	q := workflow.Queue(strings.TrimSpace(r.FormValue("queue")))
	if q == "" {
		redirectError(w, r, errors.New("queue is required"))
		return
	}

	var err error
	switch action {
	case "pause":
		err = d.w.PauseQueue(q)
	case "resume":
		err = d.w.ResumeQueue(q)
	default:
		err = fmt.Errorf("unknown queue action %q", action)
	}
	if err != nil {
		redirectError(w, r, err)
		return
	}

	redirectFlash(w, r, fmt.Sprintf("Queue %s: %s ok", q, action))
}

func (d *demo) handleQueueRateLimit(w http.ResponseWriter, r *http.Request) {
	q := workflow.Queue(strings.TrimSpace(r.FormValue("queue")))
	if q == "" {
		redirectError(w, r, errors.New("queue is required"))
		return
	}

	perSecond, err := strconv.ParseFloat(strings.TrimSpace(r.FormValue("per_second")), 64)
	if err != nil || perSecond <= 0 {
		redirectError(w, r, errors.New("per_second must be a positive number"))
		return
	}

	burst, err := strconv.Atoi(strings.TrimSpace(r.FormValue("burst")))
	if err != nil || burst < 0 {
		redirectError(w, r, errors.New("burst must be a non-negative integer"))
		return
	}

	if err := d.w.SetActivityRateLimit(q, worker.QueueRateLimit{PerSecond: perSecond, Burst: burst}); err != nil {
		redirectError(w, r, err)
		return
	}

	redirectFlash(w, r, fmt.Sprintf("Queue %s rate limit set to %.2f/s (burst %d)", q, perSecond, burst))
}

func (d *demo) handleQueueClearRateLimit(w http.ResponseWriter, r *http.Request) {
	q := workflow.Queue(strings.TrimSpace(r.FormValue("queue")))
	if q == "" {
		redirectError(w, r, errors.New("queue is required"))
		return
	}

	if err := d.w.ClearActivityRateLimit(q); err != nil {
		redirectError(w, r, err)
		return
	}

	redirectFlash(w, r, fmt.Sprintf("Queue %s rate limit cleared", q))
}

// ---- Schedule controls ----

func (d *demo) handleScheduleAction(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.FormValue("id"))
		if id == "" {
			redirectError(w, r, errors.New("schedule id is required"))
			return
		}

		var err error
		switch action {
		case "pause":
			err = d.sched.Pause(r.Context(), id)
		case "resume":
			err = d.sched.Resume(r.Context(), id)
		case "trigger":
			err = d.sched.Trigger(r.Context(), id)
		case "delete":
			err = d.sched.Delete(r.Context(), id)
		default:
			err = fmt.Errorf("unknown schedule action %q", action)
		}
		if err != nil {
			redirectError(w, r, err)
			return
		}

		redirectFlash(w, r, fmt.Sprintf("Schedule %s: %s ok", id, action))
	}
}

func (d *demo) handleScheduleCreate(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.FormValue("id"))
	interval := strings.TrimSpace(r.FormValue("interval"))
	cron := strings.TrimSpace(r.FormValue("cron"))

	if id == "" {
		redirectError(w, r, errors.New("schedule id is required"))
		return
	}
	if (interval == "") == (cron == "") {
		redirectError(w, r, errors.New("set exactly one of interval or cron"))
		return
	}

	spec := scheduler.ScheduleSpec{
		ID:       id,
		Workflow: ScheduledTick,
		Args:     []any{"manual"},
	}

	if interval != "" {
		dur, err := time.ParseDuration(interval)
		if err != nil {
			redirectError(w, r, fmt.Errorf("invalid interval: %w", err))
			return
		}
		spec.Interval = dur
	} else {
		spec.Cron = cron
	}

	if _, err := d.sched.Create(r.Context(), spec); err != nil {
		redirectError(w, r, err)
		return
	}

	redirectFlash(w, r, "Created schedule "+id)
}

// ---- Redirects ----

func redirectFlash(w http.ResponseWriter, r *http.Request, msg string) {
	http.Redirect(w, r, "/?flash="+url.QueryEscape(msg), http.StatusSeeOther)
}

func redirectError(w http.ResponseWriter, r *http.Request, err error) {
	http.Redirect(w, r, "/?error="+url.QueryEscape(err.Error()), http.StatusSeeOther)
}

func redirectCreated(w http.ResponseWriter, r *http.Request, scenario string, instance *workflow.Instance) {
	q := url.Values{}
	q.Set("created", instance.InstanceID)
	q.Set("exec", instance.ExecutionID)
	q.Set("scenario", scenario)
	http.Redirect(w, r, "/?"+q.Encode(), http.StatusSeeOther)
}

// ---- Static content ----

func scenarioList() []scenarioView {
	return []scenarioView{
		{"hello", "one activity"},
		{"tree", "three subworkflows"},
		{"parallel", "four concurrent activities"},
		{"timer", "durable 3s timer"},
		{"signal", "wait for an approve signal"},
		{"long", "1h run; cancel/terminate it"},
		{"continue", "continue-as-new chain"},
		{"retry", "flaky activity with retries"},
		{"error", "finish with an error"},
		{"panic", "panic in workflow code"},
		{"complex", "nested struct input/output"},
		{"info", "read history length"},
		{"queue", "run on demo-queue"},
		{"rate-limit", "activities on the rate-limited queue"},
		{"paused", "run on the paused queue"},
		{"chain", "auto-start ChainShip"},
		{"terminated", "create then terminate"},
	}
}

func featureList() []featureView {
	const src = "https://github.com/denisaditya0/go-workflows/tree/main/samples/"

	return []featureView{
		{"Workflows & activities", "HelloWorkflow runs the Add activity.", "/diag/?name=HelloWorkflow", "Open in diag"},
		{"Sub-workflows & tree", "TreeWorkflow starts three TreeChild children.", "/diag/?name=TreeWorkflow", "Open in diag"},
		{"Parallel execution", "ParallelWorkflow runs four activities concurrently.", "/diag/?name=ParallelWorkflow", "Open in diag"},
		{"Timers", "TimerWorkflow schedules a durable 3s timer.", "/diag/?name=TimerWorkflow", "Open in diag"},
		{"Signals", "The signal instances below are waiting for an approve signal.", "#signals", "Jump to signals"},
		{"Cancel / terminate", "Open the demo-long instance and use the buttons.", "/diag/?name=LongRunningWorkflow", "Open in diag"},
		{"Continue-as-new", "demo-continue has several executions.", "/diag/?state=continued", "Open in diag"},
		{"Retries", "RetryWorkflow retries FailFirstNTimes with backoff.", "/diag/?name=RetryWorkflow", "Open in diag"},
		{"Errors & panics", "demo-error and demo-panic finished with errors.", "/diag/?state=failed", "Open in diag"},
		{"Complex parameters", "ComplexWorkflow takes and returns nested structs.", "/diag/?name=ComplexWorkflow", "Open in diag"},
		{"Workflow info", "InfoWorkflow reads its history length at runtime.", "/diag/?name=InfoWorkflow", "Open in diag"},
		{"Custom queues", "QueueWorkflow runs on demo-queue.", "/diag/?queue=demo-queue", "Open in diag"},
		{"Rate limits", "demo-rate-limited starts at most two activities per second.", "/dashboard/api/queues/demo-rate-limited", "JSON"},
		{"Paused queues", "demo-paused is paused; its tasks wait until resumed.", "#queues", "Jump to queues"},
		{"Schedules", "Two durable schedules create ScheduledTick instances.", "/dashboard/api/schedules", "JSON"},
		{"Chains", "Completing ChainPrepare auto-starts ChainShip.", "/diag/?name=ChainShip", "Open in diag"},
		{"Registry", "Registered workflow and activity names.", "/dashboard/api/registry", "JSON"},
		{"Stats", "Queue depths and active instances.", "/dashboard/api/stats", "JSON"},
		{"Instances JSON", "Filter with ?state=, ?queue=, ?name=, and ?meta.k=v.", "/dashboard/api/instances", "JSON"},
		{"Quarantine", "Filter for dead-lettered instances (none seeded).", "/diag/?state=quarantined", "Open in diag"},
		{"Task notifications", "Postgres LISTEN/NOTIFY is enabled for this demo.", "", ""},
		{"Retention", "Time-based cleanup sample.", src + "retention", "Source"},
		{"Context propagation", "Pass values between workflows and activities.", src + "context-propagation", "Source"},
		{"Custom converter", "Replace the default JSON converter.", src + "converter", "Source"},
		{"Split workers", "Separate workflow/activity workers and queues.", src + "queues", "Source"},
		{"Orchestrator", "Single-process workflow orchestrator.", src + "orchestrator", "Source"},
	}
}

var homeTmpl = template.Must(template.New("home").Parse(homeTemplate))

const homeTemplate = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>go-workflows demo</title>
<link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
<style>
  body { background: #f8f9fa; }
  code { color: inherit; }
  .stat { font-size: 1.75rem; font-weight: 600; line-height: 1.2; }
</style>
</head>
<body>
<nav class="navbar navbar-expand-lg navbar-dark bg-dark mb-4">
  <div class="container">
    <a class="navbar-brand" href="/">go-workflows demo</a>
    <div class="navbar-nav">
      <a class="nav-link" href="/diag/">Diagnostics UI</a>
      <a class="nav-link" href="/dashboard/api/stats">Dashboard JSON</a>
      <a class="nav-link" href="/dashboard/api/registry">Registry</a>
    </div>
  </div>
</nav>

<div class="container pb-5">
  {{if .Flash}}<div class="alert alert-success">{{.Flash}}</div>{{end}}
  {{if .Error}}<div class="alert alert-danger">{{.Error}}</div>{{end}}
  {{if .Created}}
  <div class="alert alert-success">
    Created <code>{{.Created.Scenario}}</code> instance
    <a href="/diag/{{.Created.InstanceID}}/{{.Created.ExecutionID}}"><code>{{.Created.InstanceID}}</code></a>.
    Open it in the diagnostics UI to see its history and tree.
  </div>
  {{end}}

  <div class="row g-3 mb-4">
    <div class="col-6 col-md-3">
      <div class="card shadow-sm"><div class="card-body">
        <div class="text-muted small">Active instances</div>
        <div class="stat">{{if .Stats}}{{.Stats.ActiveWorkflowInstances}}{{else}}&mdash;{{end}}</div>
      </div></div>
    </div>
    <div class="col-6 col-md-3">
      <div class="card shadow-sm"><div class="card-body">
        <div class="text-muted small">Queues with pending work</div>
        <div class="stat">{{if .Stats}}{{len .Stats.PendingWorkflowTasks}} / {{len .Stats.PendingActivityTasks}}{{else}}&mdash;{{end}}</div>
        <div class="text-muted small">workflow / activity</div>
      </div></div>
    </div>
    <div class="col-6 col-md-3">
      <div class="card shadow-sm"><div class="card-body">
        <div class="text-muted small">Registered</div>
        <div class="stat">{{len .Workflows}} / {{len .Activities}}</div>
        <div class="text-muted small">workflows / activities</div>
      </div></div>
    </div>
    <div class="col-6 col-md-3">
      <div class="card shadow-sm"><div class="card-body">
        <div class="text-muted small">Schedules</div>
        <div class="stat">{{len .Schedules}}</div>
        <div class="text-muted small">durable triggers</div>
      </div></div>
    </div>
  </div>

  <div class="card shadow-sm mb-4">
    <div class="card-header">Run a scenario</div>
    <div class="card-body">
      <form method="post" action="/run" class="row g-2 align-items-end">
        <div class="col-md-8">
          <label class="form-label small mb-0">Scenario</label>
          <select name="scenario" class="form-select">
            {{range .Scenarios}}<option value="{{.Name}}">{{.Name}} &mdash; {{.Description}}</option>{{end}}
          </select>
        </div>
        <div class="col-auto"><button class="btn btn-primary" type="submit">Create instance</button></div>
      </form>
      <div class="form-text">Each click creates a new instance with a random ID. The seeded instances are already visible.</div>
    </div>
  </div>

  <h2 class="h5 mt-4">Feature checklist</h2>
  <p class="text-muted">Each row points at seeded data or a JSON endpoint that demonstrates the feature.</p>
  <div class="table-responsive mb-4">
    <table class="table table-sm table-striped table-bordered align-middle">
      <thead><tr><th>Feature</th><th>What to look at</th><th></th></tr></thead>
      <tbody>
      {{range .Features}}
        <tr>
          <td class="fw-semibold">{{.Name}}</td>
          <td>{{.Detail}}</td>
          <td class="text-end">{{if .Link}}<a class="btn btn-sm btn-outline-secondary" href="{{.Link}}">{{.Label}}</a>{{end}}</td>
        </tr>
      {{end}}
      </tbody>
    </table>
  </div>

  <h2 class="h5 mt-4" id="queues">Queues</h2>
  <div class="table-responsive mb-2">
    <table class="table table-sm table-striped table-bordered align-middle">
      <thead><tr><th>Queue</th><th>State</th><th>Rate limit</th><th>Pending workflow</th><th>Pending activity</th><th>Controls</th></tr></thead>
      <tbody>
      {{range .Queues}}
        <tr>
          <td><code>{{.Name}}</code></td>
          <td>{{if .Paused}}<span class="badge text-bg-warning">paused</span>{{else}}<span class="badge text-bg-success">running</span>{{end}}</td>
          <td>{{if .RateLimit}}<code>{{.RateLimit}}</code>{{else}}<span class="text-muted">unlimited</span>{{end}}</td>
          <td>{{.PendingWorkflow}}</td>
          <td>{{.PendingActivity}}</td>
          <td class="d-flex flex-wrap gap-1">
            {{if .Paused}}
            <form method="post" action="/queue/resume"><input type="hidden" name="queue" value="{{.Name}}"><button class="btn btn-sm btn-outline-success">Resume</button></form>
            {{else}}
            <form method="post" action="/queue/pause"><input type="hidden" name="queue" value="{{.Name}}"><button class="btn btn-sm btn-outline-warning">Pause</button></form>
            {{end}}
            <form method="post" action="/queue/rate-limit" class="d-flex gap-1">
              <input type="hidden" name="queue" value="{{.Name}}">
              <input name="per_second" class="form-control form-control-sm" style="width:4.5rem" value="2" aria-label="per second">
              <input name="burst" class="form-control form-control-sm" style="width:3.5rem" value="2" aria-label="burst">
              <button class="btn btn-sm btn-outline-primary">Limit</button>
            </form>
            <form method="post" action="/queue/clear-rate-limit"><input type="hidden" name="queue" value="{{.Name}}"><button class="btn btn-sm btn-outline-secondary">Clear</button></form>
          </td>
        </tr>
      {{end}}
      </tbody>
    </table>
  </div>
  <p class="text-muted small"><code>demo-paused</code> starts paused; <code>demo-rate-limited</code> is capped at 2 activities/s. Pause a queue, run a scenario on it, and watch the pending counts.</p>

  <h2 class="h5 mt-4" id="signals">Signal-waiting instances</h2>
  {{if .SignalInstances}}
  <div class="table-responsive mb-4">
    <table class="table table-sm table-bordered align-middle">
      <thead><tr><th>Instance</th><th>Created</th><th>Send signal</th></tr></thead>
      <tbody>
      {{range .SignalInstances}}
        <tr>
          <td><a href="/diag/{{.Instance.InstanceID}}/{{.Instance.ExecutionID}}"><code>{{.Instance.InstanceID}}</code></a></td>
          <td><small class="text-muted">{{.CreatedAt.Format "15:04:05"}}</small></td>
          <td>
            <form method="post" action="/signal" class="d-flex gap-1">
              <input type="hidden" name="instance" value="{{.Instance.InstanceID}}">
              <input name="name" class="form-control form-control-sm" style="width:8rem" value="approve">
              <input name="payload" class="form-control form-control-sm" style="width:8rem" value="ok">
              <button class="btn btn-sm btn-outline-dark">Send</button>
            </form>
          </td>
        </tr>
      {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <p class="text-muted">No signal-waiting instances right now. Run the <code>signal</code> scenario.</p>
  {{end}}

  <h2 class="h5 mt-4">Schedules</h2>
  <div class="table-responsive mb-3">
    <table class="table table-sm table-striped table-bordered align-middle">
      <thead><tr><th>ID</th><th>Workflow</th><th>Trigger</th><th>State</th><th>Next run</th><th>Fired</th><th>Controls</th></tr></thead>
      <tbody>
      {{range .Schedules}}
        <tr>
          <td><code>{{.ID}}</code></td>
          <td><code>{{.WorkflowName}}</code></td>
          <td>{{if .Cron}}<code>{{.Cron}}</code>{{else}}every <code>{{.Interval}}</code>{{end}}</td>
          <td>{{if .Enabled}}<span class="badge text-bg-success">enabled</span>{{else}}<span class="badge text-bg-secondary">paused</span>{{end}}</td>
          <td><small>{{.NextRunAt.Format "15:04:05"}}</small></td>
          <td>{{.NumFired}}</td>
          <td class="d-flex flex-wrap gap-1">
            {{if .Enabled}}
            <form method="post" action="/schedule/pause"><input type="hidden" name="id" value="{{.ID}}"><button class="btn btn-sm btn-outline-warning">Pause</button></form>
            {{else}}
            <form method="post" action="/schedule/resume"><input type="hidden" name="id" value="{{.ID}}"><button class="btn btn-sm btn-outline-success">Resume</button></form>
            {{end}}
            <form method="post" action="/schedule/trigger"><input type="hidden" name="id" value="{{.ID}}"><button class="btn btn-sm btn-outline-primary">Trigger</button></form>
            <form method="post" action="/schedule/delete"><input type="hidden" name="id" value="{{.ID}}"><button class="btn btn-sm btn-outline-danger">Delete</button></form>
          </td>
        </tr>
      {{end}}
      </tbody>
    </table>
  </div>
  <div class="card shadow-sm mb-4">
    <div class="card-header">Create a schedule</div>
    <div class="card-body">
      <form method="post" action="/schedule/create" class="row g-2 align-items-end">
        <div class="col-auto"><label class="form-label small mb-0">ID</label><input name="id" class="form-control form-control-sm" placeholder="my-tick"></div>
        <div class="col-auto"><label class="form-label small mb-0">Interval</label><input name="interval" class="form-control form-control-sm" placeholder="10s"></div>
        <div class="col-auto"><label class="form-label small mb-0">or Cron</label><input name="cron" class="form-control form-control-sm" placeholder="@every 15s"></div>
        <div class="col-auto"><button class="btn btn-sm btn-primary">Create</button></div>
      </form>
      <div class="form-text">Exactly one of interval or cron. The schedule creates <code>ScheduledTick</code> instances.</div>
    </div>
  </div>

  <div class="row g-4 mt-4">
    <div class="col-md-6">
      <h2 class="h5">Registered workflows</h2>
      <ul class="list-group">{{range .Workflows}}<li class="list-group-item"><code>{{.}}</code></li>{{end}}</ul>
    </div>
    <div class="col-md-6">
      <h2 class="h5">Registered activities</h2>
      <ul class="list-group">{{range .Activities}}<li class="list-group-item"><code>{{.}}</code></li>{{end}}</ul>
    </div>
  </div>

  <h2 class="h5 mt-4">Dashboard JSON API</h2>
  <p class="text-muted">The same data is available as JSON from the <code>dashboard</code> package:</p>
  <ul>
    <li><a href="/dashboard/api/stats"><code>/dashboard/api/stats</code></a> &mdash; queue depths and active instances</li>
    <li><a href="/dashboard/api/registry"><code>/dashboard/api/registry</code></a> &mdash; registered workflows/activities</li>
    <li><a href="/dashboard/api/instances"><code>/dashboard/api/instances</code></a> &mdash; paginated instances (filters: <code>state</code>, <code>queue</code>, <code>name</code>)</li>
    <li><a href="/dashboard/api/schedules"><code>/dashboard/api/schedules</code></a> &mdash; durable schedules</li>
    <li><a href="/dashboard/api/queues/demo-queue"><code>/dashboard/api/queues/{queue}</code></a> &mdash; pause/resume and rate limits</li>
  </ul>
  <p class="text-muted small">Instance detail: <code>/dashboard/api/instances/{instanceID}/{executionID}?history=true</code>. Tree: <code>.../tree</code>.</p>

  <hr class="my-4">
  <p class="text-muted small">Loopback only by default. The diagnostics UI and JSON API expose workflow inputs/results and state-changing actions; do not bind them to a public interface without authentication.</p>
</div>
</body>
</html>
`
