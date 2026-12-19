# Design: bounded command state in the workflow executor

Status: design only (needs the Postgres-free unit tests below and a long-history
soak before implementation).

## Problem

`internal/workflowstate.WfState` keeps every command a workflow has ever issued:

```go
commands     []command.Command      // append-only
commandIndex map[int64]command.Command
```

`AddCommand` appends and indexes; nothing removes. A long-lived executor (the
normal case: the cache keeps it alive across tasks) therefore retains one entry
per `ExecuteActivity`, `ScheduleTimer`, `SideEffect`, `CreateSubWorkflowInstance`
and `SpawnWorkflow` call for its whole execution. History is bounded separately
(`MaxHistorySize`/`MaxHistoryBytes`), so this is the last per-instance structure
whose size tracks history length rather than current in-flight work.

`pendingFutures` is already pruned (`RemoveFuture` on completion/cancel), so
commands are the outlier. `pendingSignals` has its own caps now.

## Why Done commands are still reachable

Completed commands cannot simply be deleted, because five handlers look a
command up **by the schedule event ID carried by an event**:

- `handleActivityCompleted` / `handleActivityFailed` — call `Done()` on the
  command, and (critically) detect an *abandoned* attempt: when the
  schedule-to-close timer fired first, the command is already `Done` and the
  late completion must be ignored (`executor.go:497`, `:533`).
- `handleTimerFired` / `handleTimerCanceled` — move a timer command to
  `Done`/`Canceled`.
- `handleSideEffectResult`, `handleSubWorkflowCompleted`/`Failed`,
  `handleSubWorkflowCancellationRequest` — same shape.

Schedule event IDs are unique per execution and monotonic, and each command
produces at most **two** observable events: the one that resolves it, plus the
abandoned-activity case (timer, then a late activity event). There is no third.

## Key observation

After the executor has consumed the resolving event for an ID, no later event
for that ID can arrive — **except** for an abandoned activity attempt. So:

- a command whose resolving event was processed can be dropped; and
- an abandoned attempt needs only a tiny marker, not the whole command.

## Proposed change

### 1. Tombstone for abandoned attempts

```go
// WfState
abandoned map[int64]struct{} // ids whose attempt was abandoned by a timeout
abandonedQ []int64           // FIFO for pruning
```

`handleActivityCompleted`/`Failed` first check `IsAbandoned(id)` and return
early; the command itself is gone.

`MarkAbandoned(id)` inserts into the set, capped at
`maxAbandonedCommands` (suggest 4096). On overflow the oldest entry is evicted.
If the evicted ID's late event later arrives, the executor falls through to the
existing "no pending future" error — a task failure that the retry/quarantine
path already handles, logged. That is bounded, visible, and only reachable by a
workflow that abandons >4k attempts without rotating.

The tombstone is per-executor-lifetime, like the commands: after cache eviction
the executor replays history, re-creates the timer/attempt commands and
re-derives the abandonment inside the same task, so no durable state is needed.
This is the same reason the current `Done()` flag is not persisted.

### 2. Remove commands when their event is consumed

Add `RemoveCommand(id)` to `WfState` and call it from each resolving handler
after `Done()` (activity completion/failure, timer fired/canceled, side effect
result, sub-workflow completion/failure/cancellation, workflow completion —
`CompleteWorkflowCommand` can be dropped after the terminal event is emitted).

`Commands()` is iterated to execute pending commands and **order is
determinism-relevant** (it defines the order events are appended). Keep the
slice; store `nil` in the removed slot and splice-compact when live entries drop
below half, so iteration stays ordered and amortized O(1):

```go
func (wf *WfState) RemoveCommand(id int64) {
    if c, ok := wf.commandIndex[id]; ok {
        delete(wf.commandIndex, id)
        for i, x := range wf.commands {
            if x == c { wf.commands[i] = nil; wf.live--; break }
        }
        if wf.live*2 < len(wf.commands) { wf.compact() }
    }
}
```

`Commands()` returns the slice; the executor already skips
`CommandState_Done`. Make it skip `nil` too (or compact eagerly before
returning).

### 3. Bounds after the change

| Structure | Bound |
|---|---|
| `commands` / `commandIndex` | in-flight commands only (usually a handful) |
| `abandoned` | `maxAbandonedCommands` |
| `pendingFutures` | in-flight futures (already) |
| `pendingSignals` | per-instance signal caps (already) |

## Risks and alternatives

- **Determinism.** No event ordering changes: the slice order is preserved and
  only consumed commands disappear. Replay re-creates commands exactly as
  today. A regression test must replay a recorded history with pruning enabled
  and compare executed event sequences.
- **Late events beyond the cap.** Documented failure mode described above. The
  alternative (unbounded tombstones) just moves the leak.
- **Alternative: rely on ContinueAsNew.** Rotation already resets executor
  state, but it is workflow-authored; libraries should not require users to
  rotate to stay bounded.
- **Alternative: command snapshots.** Persisting command state would be a
  schema change and a determinism surface; not worth it for this payload.

## Test plan (no database required)

1. A loop issuing 50k activities to completion keeps
   `len(commandIndex)+abandoned <= maxAbandonedCommands + smallConst`, while the
   workflow result is unchanged.
2. Abandoned attempt (schedule-to-close timer) followed by a late completion is
   still ignored, with the command removed after the timer fires.
3. More than `maxAbandonedCommands` abandonments: the oldest late completion
   produces the documented error, newer ones are still ignored.
4. Existing replay tests plus a new full-history replay comparison (event
   sequence equality) with and without pruning.
5. `-race` stress: commands added/removed while `Commands()` iterates (single
   goroutine today; assert no aliasing of the backing array).
