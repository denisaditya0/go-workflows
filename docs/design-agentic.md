# go-workflows v3 — Agentic Workflow Layer (v3.3 candidate)

Status: **proposal for discussion** (no code written). Depends on v3.0–v3.2
primitives described in `docs/design-v3-features.md` and
`docs/design-v3-releases.md`.

---

## 1. Why an agentic layer fits

A durable workflow engine already provides what an AI agent runtime needs:

- **Survive crashes / restarts** between steps (replay).
- **Long waits** (timers, approvals) without keeping compute alive.
- **Retries / timeouts / heartbeats** around side-effecting calls (LLM, tools).
- **At-least-once activities + deterministic orchestration** around the
  non-deterministic model calls.
- **History** as an audit log of every step and its result.

What durable execution does *not* give you out of the box is an opinionated
way to model an agent session: message history, tool registry, budgets,
approval gates, multi-agent fan-out, streaming, and memory. The agentic layer
is a thin, optional package that turns the engine primitives into those
building blocks.

**Principle: the core stays domain-neutral.** No LLM SDK, no MCP protocol, no
vector database, no prompt templating in the engine or root module. All agent
code lives in a separate optional Go module/package (`agent`, proposed v3.3)
built on public v3 APIs only.

---

## 2. Agent concept → go-workflows primitive

| Agent concept | go-workflows v3 primitive |
|---|---|
| **Session / conversation** | A workflow instance keyed by session ID (`instance_id = session_id`); one active execution per key (unique active index) |
| **LLM call** | An activity (`activity.ExecuteActivity`) with retry/timeout/heartbeat; deterministic replay records the result |
| **Tool call** | An activity or a sub-workflow; per-tool retry/timeout policies; tool idempotency keys |
| **Tool sandboxing** | v3.2 worker labels/affinity — dedicated tool workers |
| **Message history / memory** | Workflow state (variables/history) + blob offload for large context; search attributes for session metadata |
| **Streaming output** | v3.1 SSE event stream, or signals to a client-facing workflow |
| **Steering while running** | Signals (async messages), Updates (synchronous, validated instructions) |
| **Human approval** | Updates (v3.0) or Awakeables (v3.1) with durable wait + timeout |
| **Budgets (steps, tokens, cost)** | Workflow-level counters + v3.1 concurrency keys / rate limits + v3.2 quotas |
| **Multi-agent / supervisor** | Sub-workflows / child workflows (parent close policy) + `workflow.Map` / DAG (v3.1) |
| **Reactive sessions** | v3.1 event triggers (webhook/chat event → workflow) + durable scheduler |
| **Long sessions** | Explicit `ContinueAsNew` + compact summary in the new input |
| **Observability** | OpenTelemetry middleware spans for LLM/tool calls; dashboard lineage |
| **Testing** | `tester` with mocked LLM/tool activities; deterministic replay tests |

---

## 3. Proposed `agent` package (v3.3)

### 3.1 Session workflow helper

```go
type Config struct {
    Model      string
    System     string
    Tools      []Tool
    MaxSteps   int
    MaxTokens  int
    MaxCost    float64
    Approval   ApprovalPolicy // never | per-tool | always
}

// Runs an agent session as a workflow. The workflow instance ID is the session ID.
func Run(ctx workflow.Context, cfg Config, input string) (Result, error)
```

Under the hood `Run` loops:
1. Build the prompt (system + history + tool schema).
2. Execute the LLM call as an activity (`agent.LLM`), recording usage.
3. If the model requests tool calls → execute each as an activity (parallel via
   `workflow.Map` when safe), appending results to history.
4. Enforce budget (steps, tokens, cost); on exhaustion, return a typed
   `*agent.BudgetError` or summarize and stop.
5. Repeat until final answer or `MaxSteps`.

History growth is bounded by the developer calling `ContinueAsNew` occasionally
(the agent helper can expose `agent.MaybeContinueAsNew(ctx, state)` using a
history-length check — still explicit, per ADR-009).

### 3.2 Tool registry

```go
type Tool struct {
    Name        string
    Description string
    InputSchema json.RawMessage
    Retry       workflow.RetryOptions
    Timeout     time.Duration
    Idempotent  bool
    Handler     any // activity function or sub-workflow
}
```

- The registry is plain Go; tool calls are scheduled as activities.
- A tool that must not run without a human gets an `ApprovalPolicy` gate
  (§3.4).
- Non-idempotent tools get an automatic idempotency key derived from
  `(instance, step, tool, arguments)` (recorded in history) so retries are
  visible; the handler checks it if calling an external API.

### 3.3 Budgets and rate limits

- `MaxSteps`, `MaxTokens`, `MaxCost` are enforced **inside workflow code**
  (deterministic counters). Token/cost usage is returned by the LLM activity
  and recorded in history.
- Provider throughput protection uses the engine's flow-control primitives:
  `ActivityOptions.ConcurrencyKey` + rate limits (v3.1) or per-tenant quotas
  (v3.2). No bespoke budget engine.
- Budget/usage metrics emitted via `engine/metrics` (tokens counter, cost
  histogram).

### 3.4 Human-in-the-loop approvals

- Per-tool or global approval gates:
  - Built on **Updates** (v3.0): `workflow.SetUpdateHandler(ctx, "approval", ...)`
    accepts `{requestID, approved, comment}`; the workflow waits via a future or
    `workflow.Select` with a timeout.
  - Or **Awakeables** (v3.1): `workflow.NewAwakeable[Decision](ctx, "tool:x")`
    returns a token for an approval UI/webhook; `client.ResolveAwakeable`.
- Approval request/response are recorded in history (auditable).
- Timeout → configurable default deny (or escalate via another signal).

### 3.5 Memory and context

- Conversation history lives in workflow state (variables) — durable by replay.
- Large context (retrieved documents, long transcripts) is stored in **blobs**
  (v3.0 offload) and referenced, never copied through events.
- Session metadata (user, tenant, model, status) goes into **search
  attributes** (v3.0) for listing/filtering in the dashboard.
- A `memory` helper can summarize older turns into a durable summary string to
  bound state size (application/LLM choice, not engine logic).

### 3.6 Streaming and steering

- **Streaming tokens**: an activity can heartbeat progress chunks
  (`activity.Heartbeat` → heartbeat details) and a v3.1 SSE endpoint tails them;
  or the agent emits `workflow.SignalWorkflow` chunks to a UI-facing workflow.
- **Steering**: clients send `Signal` (new user message while running) or
  `Update` (add instruction, wait for ack); the agent loop selects on the
  signal channel between steps.

### 3.7 Multi-agent

- **Supervisor → worker agents**: sub-workflows (`CreateSubWorkflowInstance`)
  with `ParentClosePolicy`; each child has its own session ID and budgets.
- **Parallel tool calls / sub-agents**: `workflow.Map` with parallelism, or the
  DAG helper (v3.1) for fixed plans.
- **Fan-out on data**: RAG chunk processing = `workflow.Map` over chunks; each
  chunk is a durable sub-workflow.

### 3.8 Reactive sessions

- **Chat message arrives** → `client.PublishEvent` (v3.1 event triggers) with
  `Singleton` per session key, or `SignalWithStart` in v3.0 (already atomic).
  `SignalWithStart` is the v3.0 path: if the session workflow is active, deliver
  the message; if finished, start a new execution — one atomic call.
- **Scheduled agent runs** → durable scheduler (cron/interval).
- **Webhook / tool callback** → awakeable or update.

---

## 4. Example: a durable tool-using agent

```go
func SupportAgent(ctx workflow.Context) (agent.Result, error) {
    return agent.Run(ctx, agent.Config{
        Model:     "reasoner-1",
        System:    "You are a support agent. Use tools to look up orders.",
        MaxSteps:  12,
        MaxTokens: 50_000,
        Approval:  agent.ApprovalPolicy{Tools: []string{"issue_refund"}},
        Tools: []agent.Tool{
            {Name: "get_order", Handler: LookupOrder},
            {Name: "issue_refund", Handler: IssueRefund, Retry: refundRetry},
        },
    }, "Where is order 123?")
}

// main: start or continue the session atomically
instance, err := c.SignalWithStart(ctx,
    client.WorkflowInstanceOptions{InstanceID: "support:" + userID, ReusePolicy: client.ReusePolicyAllowDuplicate},
    SupportAgent, nil, "message", userMessage)
```

The same workflow survives restarts, retries the LLM call on failure, waits days
for an approval via Update/Awakeable, streams chunks over SSE, and shows the
full step history in the dashboard lineage view.

---

## 5. Non-goals

- No model hosting, no vector database, no embeddings store, no prompt
  templating engine in the module.
- No provider SDK dependencies in the root module: adapter modules (e.g.
  `agent/openai`, `agent/anthropic`, `agent/mcp`) are separate Go modules that
  users add explicitly.
- No MCP protocol implementation in the core (an adapter package can map MCP
  tools to `agent.Tool`).
- No automatic agent/LLM retry policy that bypasses workflow determinism:
  calls are always activities, retries always via `RetryOptions`.

---

## 6. Delivery

Proposed as **v3.3.0** (after v3.0–v3.2 land):

| Dependency | Needed for |
|---|---|
| v3.0.0 | Updates (approvals), search attributes, blob offload, OTel |
| v3.1.0 | Awakeables, event triggers, SSE, concurrency keys, DAG |
| v3.2.0 | Worker labels for tool sandboxes, quotas |

The `agent` module ships with: session helper, tool registry, budget accounting,
approval helpers, streaming helper, 2–3 runnable samples (support agent,
RAG pipeline, multi-agent supervisor), and a tester-based unit test kit with a
fake LLM.
