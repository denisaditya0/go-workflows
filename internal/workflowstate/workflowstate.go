package workflowstate

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/command"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
)

type key int

var workflowCtxKey key

type DecodingSettable struct {
	Set  func(v payload.Payload, err error) error
	Name string
}

// Use this to track futures for the workflow state. It's required to map the generic Future interface
// to a type without type parameters.
func AsDecodingSettable[T any](cv converter.Converter, name string, f sync.SettableFuture[T]) *DecodingSettable {
	return &DecodingSettable{
		Name: name,
		Set: func(v payload.Payload, err error) error {
			if f.HasValue() {
				return fmt.Errorf("future already has value")
			}

			var t T
			if v != nil {
				if err := cv.From(v, &t); err != nil {
					return fmt.Errorf("failed to decode future: %v", err)
				}
			}

			f.Set(t, err)

			return nil
		},
	}
}

type signalChannel struct {
	receive func(payload.Payload) error
	channel interface{}
}

type WfState struct {
	instance        *core.WorkflowInstance
	scheduleEventID int64
	commands        []command.Command
	commandIndex    map[int64]command.Command
	pendingFutures  map[int64]*DecodingSettable
	replaying       bool

	// liveCommands counts non-nil entries in commands, so the slice can be
	// compacted (and stay ordered) after resolved commands are removed.
	liveCommands int

	// abandoned remembers schedule event IDs whose activity attempt was abandoned
	// by a workflow-side timeout. The command itself is removed, but a late
	// completion/failure for that ID must still be ignored deterministically.
	// Capped at maxAbandonedCommands (FIFO) so it cannot grow with history.
	abandoned  map[int64]struct{}
	abandonedQ []int64

	pendingSignals map[string][]payload.Payload
	signalChannels map[string]*signalChannel

	// signalErr records the first signal payload that failed to decode while
	// replaying a pending signal. The executor surfaces it as a task error
	// (deterministically) instead of panicking the worker.
	signalErr error

	logger *slog.Logger

	clock         clock.Clock
	time          time.Time
	historyLength int64

	// activityTimeoutTimers enables workflow-side schedule-to-close timers for
	// activities. The tester disables it to keep deadline-based enforcement
	// deterministic under its mock clock.
	activityTimeoutTimers bool
}

func NewWorkflowState(instance *core.WorkflowInstance, logger *slog.Logger, clock clock.Clock) *WfState {
	state := &WfState{
		instance:        instance,
		commands:        []command.Command{},
		commandIndex:    make(map[int64]command.Command),
		scheduleEventID: 1,
		pendingFutures:  map[int64]*DecodingSettable{},

		pendingSignals: map[string][]payload.Payload{},
		signalChannels: make(map[string]*signalChannel),

		abandoned: make(map[int64]struct{}),

		clock: clock,

		activityTimeoutTimers: true,
	}

	state.logger = NewReplayLogger(state, logger)

	return state
}

func WorkflowState(ctx sync.Context) *WfState {
	return ctx.Value(workflowCtxKey).(*WfState)
}

func WithWorkflowState(ctx sync.Context, wfState *WfState) sync.Context {
	return sync.WithValue(ctx, workflowCtxKey, wfState)
}

func (wf *WfState) GetNextScheduleEventID() int64 {
	scheduleEventID := wf.scheduleEventID
	wf.scheduleEventID++
	return scheduleEventID
}

func (wf *WfState) TrackFuture(scheduleEventID int64, f *DecodingSettable) {
	wf.pendingFutures[scheduleEventID] = f
}

func (wf *WfState) PendingFutureNames() map[int64]string {
	result := map[int64]string{}
	for id, f := range wf.pendingFutures {
		result[id] = f.Name
	}

	return result
}

func (wf *WfState) HasPendingFutures() bool {
	return len(wf.pendingFutures) > 0
}

func (wf *WfState) FutureByScheduleEventID(scheduleEventID int64) (*DecodingSettable, bool) {
	f, ok := wf.pendingFutures[scheduleEventID]
	return f, ok
}

func (wf *WfState) RemoveFuture(scheduleEventID int64) {
	delete(wf.pendingFutures, scheduleEventID)
}

func (wf *WfState) Commands() []command.Command {
	return wf.commands
}

func (wf *WfState) AddCommand(cmd command.Command) {
	wf.commands = append(wf.commands, cmd)
	wf.commandIndex[cmd.ID()] = cmd
	wf.liveCommands++
}

func (wf *WfState) CommandByScheduleEventID(scheduleEventID int64) command.Command {
	return wf.commandIndex[scheduleEventID]
}

// maxAbandonedCommands caps the abandoned-attempt tombstone. Abandonments are
// rare (a workflow-side timeout beat the activity); the cap keeps a pathological
// workflow from turning the tombstone into another unbounded structure.
const maxAbandonedCommands = 4096

// RemoveCommand forgets a resolved command. The ordered slice keeps a nil hole so
// the execution order of the remaining commands is unchanged, and is compacted
// when fewer than half the entries are live.
//
// This is safe because schedule event IDs are unique per execution: once a
// command's resolving event has been processed, no further event for that ID can
// arrive - except a late activity completion after an abandoned attempt, which
// MarkAbandoned covers.
func (wf *WfState) RemoveCommand(scheduleEventID int64) {
	c, ok := wf.commandIndex[scheduleEventID]
	if !ok {
		return
	}

	delete(wf.commandIndex, scheduleEventID)

	for i, existing := range wf.commands {
		if existing == nil {
			continue
		}
		if existing.ID() == c.ID() {
			wf.commands[i] = nil
			wf.liveCommands--
			break
		}
	}

	// Compact eagerly so Commands() never exposes holes and the executor's
	// iteration order stays dense. Live commands are in-flight work (small), so
	// this is cheap.
	if wf.liveCommands < len(wf.commands) {
		wf.compactCommands()
	}
}

func (wf *WfState) compactCommands() {
	compacted := make([]command.Command, 0, wf.liveCommands)
	for _, c := range wf.commands {
		if c != nil {
			compacted = append(compacted, c)
		}
	}
	wf.commands = compacted
}

// MarkAbandoned records that an activity attempt was abandoned by a timeout and
// removes its command: a later completion/failure for this schedule event ID is
// ignored instead of failing the task. The set is bounded; the oldest ID is
// dropped past maxAbandonedCommands (a late event for it then fails the task,
// which the retry/quarantine path already handles and logs).
func (wf *WfState) MarkAbandoned(scheduleEventID int64) {
	if _, ok := wf.abandoned[scheduleEventID]; ok {
		return
	}

	if len(wf.abandonedQ) >= maxAbandonedCommands {
		oldest := wf.abandonedQ[0]
		wf.abandonedQ = wf.abandonedQ[1:]
		delete(wf.abandoned, oldest)
	}

	wf.abandoned[scheduleEventID] = struct{}{}
	wf.abandonedQ = append(wf.abandonedQ, scheduleEventID)

	wf.RemoveCommand(scheduleEventID)
}

// IsAbandoned reports whether the schedule event ID belongs to an abandoned
// activity attempt whose late completion must be ignored.
func (wf *WfState) IsAbandoned(scheduleEventID int64) bool {
	_, ok := wf.abandoned[scheduleEventID]
	return ok
}

func (wf *WfState) SetReplaying(replaying bool) {
	wf.replaying = replaying
}

func (wf *WfState) Replaying() bool {
	return wf.replaying
}

func (wf *WfState) SetTime(t time.Time) {
	wf.time = t
}

func (wf *WfState) Time() time.Time {
	return wf.time
}

func (wf *WfState) Instance() *core.WorkflowInstance {
	return wf.instance
}

func (wf *WfState) Logger() *slog.Logger {
	return wf.logger
}

// SetSignalError records the first signal-decode error. Subsequent errors are
// ignored so the first failure (and its payload name) is preserved.
func (wf *WfState) SetSignalError(err error) {
	if err == nil || wf.signalErr != nil {
		return
	}
	wf.signalErr = err
}

// SignalError returns the recorded signal-decode error, if any.
func (wf *WfState) SignalError() error {
	return wf.signalErr
}

func (wf *WfState) SetHistoryLength(length int64) {
	wf.historyLength = length
}

func (wf *WfState) HistoryLength() int64 {
	return wf.historyLength
}

func (wf *WfState) ActivityTimeoutTimers() bool {
	return wf.activityTimeoutTimers
}

func (wf *WfState) SetActivityTimeoutTimers(enabled bool) {
	wf.activityTimeoutTimers = enabled
}
