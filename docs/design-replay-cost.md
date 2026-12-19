# Design: replay cost on executor cache miss

Status: implemented (option 1). The executor is pinned until its next due task:
`backend.WorkflowTaskDueForInstance` + `executor.Pinner`, window
`WorkflowExecutorCachePinWindow` (default 1h, negative disables). Options 2-4
below remain rejected/optional as described.

## Where the cost is

A cached executor continues the workflow coroutine from where it stopped. On a
cache miss the executor is rebuilt and `catchupOnHistory` replays every history
event through the workflow coroutine before the new task is applied
(`internal/workflowengine/executor.go`). For a fresh executor the read starts at
`lastSequenceID = 0`, i.e. the whole history.

The cache evicts on TTL (default 10s) *and* capacity (default 128 entries). A
workflow that waits on a timer or a sparse signal for longer than the TTL loses
its executor between every task; each such task pays a full replay. For a
workflow with `T` tasks and history size `H`, the lifetime cost is roughly
`T * replay(H)` — quadratic when tasks are spread out (the audit's
`O(history²)`).

This is not a design flaw unique to us: Temporal keeps workflow tasks "sticky"
to one host with a cache and a `StickyScheduleToStartTimeout` (minutes), and
falls back to full replay on a miss. Replay *is* the recovery model; the lever is
how often a miss happens.

## Options

### 1. Pin an executor until its next due task (recommended)

The engine now already knows when the next task for an execution may arrive:
`backend.TaskClaim.NextDue` and the per-instance variant of that query (a single
indexed lookup on `pending_events(instance_id, execution_id, visible_at)` plus
the instance's lease window).

After a task completes (instance still active), refresh the cache entry's TTL to
`min(nextDue - now + margin, pinWindow)`. A workflow sleeping for 5 minutes
keeps its executor for those 5 minutes instead of replaying on the timer task.

Rules:

- `pinWindow` is a new option (`WorkflowExecutorCachePinWindow`, default e.g.
  1h; `0` disables pinning). TTL eviction remains for workflows with no future
  task within the window.
- Capacity still wins: a pinned entry can be evicted by LRU pressure. Pinning
  changes *when* entries expire, not the memory ceiling.
- One extra per-completed-task query (`next due for this instance`), on a path
  that already writes several rows; measurable but small.
- No schema change, no history change, replay remains the fallback.

### 2. Do not snapshot

Persisting executor state is not viable for this engine: the workflow runs on a
Go coroutine (`internal/sync`) whose stack cannot be serialized. Temporal-style
deterministic replay + caching is the only sound approach without replacing the
execution model.

### 3. Bound history from the workflow side

`workflow.ContinueAsNew` already resets `H`. The remaining workflow-controlled
rotation helpers (`NextMonth`, carry signals) are in `docs/handoff-1.27.0.md`
§3; recommending rotation for genuinely long-lived workflows is orthogonal to
this item and stays as is.

### 4. Page the replay read (not recommended alone)

`HistoryPager` exists; paging the replay read reduces peak memory for huge
histories but not total work or latency. Could be layered on if a history is
large enough that one response is a problem (ties into `MaxHistoryBytes`,
deliberately out of scope).

## Suggested implementation order

1. Add a replay metric (`workflow.task.replay` timing + event count) so the
   effect is measurable; the task timing already exists, but it conflates replay
   with execution.
2. Add the per-instance next-due helper next to `ClaimWorkflowTasks`
   (`NextWorkflowTaskDueForInstance`), backed by the existing pending-events
   index.
3. Extend the cache entry with `Refresh(instance, until)` (or reuse the existing
   `Store` update path with a computed TTL) and call it after `Complete` for
   active instances.
4. Benchmarks: replay a 10k-event history; compare tasks/second with pinning
   disabled/enabled and with a 10s vs 5m TTL.

## Risks

- **Memory**: pinning increases the average number of live executors; the
  capacity bound (default 128) and a pin window keep it predictable. Operators
  can lower the window or capacity.
- **Stale executors**: a pinned executor is still evicted when capacity or the
  window demands; replay is unchanged, so correctness is untouched.
- **Extra query per task**: bounded and indexed; measure before defaulting the
  window.
