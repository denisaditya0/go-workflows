package workflowstate

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/backend/converter"
	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/internal/command"
	"github.com/denisaditya0/go-workflows/internal/sync"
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
}

func (wf *WfState) CommandByScheduleEventID(scheduleEventID int64) command.Command {
	return wf.commandIndex[scheduleEventID]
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
