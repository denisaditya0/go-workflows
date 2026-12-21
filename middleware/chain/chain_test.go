package chain

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/require"
)

func TestInstanceID(t *testing.T) {
	a := InstanceID("orders", "order-1")
	b := InstanceID("orders", "order-1")
	c := InstanceID("orders", "order-2")
	d := InstanceID("other", "order-1")

	require.Equal(t, a, b, "same input must produce the same ID")
	require.NotEqual(t, a, c, "different source must produce a different ID")
	require.NotEqual(t, a, d, "different chain must produce a different ID")
	require.Len(t, a, len("orders")+1+16)
	require.LessOrEqual(t, len(a), core.MaxInstanceIDLength)
}

func TestRules_RegisterValidation(t *testing.T) {
	rules := NewRules(nil)

	require.Error(t, rules.Register(ChainSpec{Source: "a", Target: "b"}), "empty ID")
	require.Error(t, rules.Register(ChainSpec{ID: "c", Source: "", Target: "b"}), "empty source")
	require.Error(t, rules.Register(ChainSpec{ID: "c", Source: "a", Target: ""}), "empty target")
	require.Error(t, rules.Register(ChainSpec{ID: "c", Source: "a", Target: "b", Queue: "x"}), "invalid queue")
	require.Error(t, rules.Register(ChainSpec{ID: "c", Source: "a", Target: "b", Trigger: Trigger(99)}), "invalid trigger")

	require.NoError(t, rules.Register(ChainSpec{ID: "c", Source: "a", Target: "b"}))
}

func TestRules_Match(t *testing.T) {
	rules := NewRules(nil)

	require.NoError(t, rules.Register(ChainSpec{ID: "on-complete", Source: "source", Target: "t1"}))
	require.NoError(t, rules.Register(ChainSpec{
		ID: "on-fail", Source: "source", Target: "t2", Trigger: TriggerFailed,
	}))
	disabled := false
	require.NoError(t, rules.Register(ChainSpec{
		ID: "disabled", Source: "source", Target: "t3", Enabled: &disabled,
	}))

	completed := rules.match("source", TriggerCompleted)
	require.Len(t, completed, 1)
	require.Equal(t, "on-complete", completed[0].id)

	failed := rules.match("source", TriggerFailed)
	require.Len(t, failed, 1)
	require.Equal(t, "on-fail", failed[0].id)

	require.Empty(t, rules.match("source", TriggerCanceled))
	require.Empty(t, rules.match("unknown", TriggerCompleted))
}

func TestRules_RegisterReplaces(t *testing.T) {
	rules := NewRules(nil)

	require.NoError(t, rules.Register(ChainSpec{ID: "c", Source: "old", Target: "t1"}))
	require.NoError(t, rules.Register(ChainSpec{ID: "c", Source: "new", Target: "t2"}))

	require.Empty(t, rules.match("old", TriggerCompleted), "old source must be removed on replace")
	matched := rules.match("new", TriggerCompleted)
	require.Len(t, matched, 1)
	require.Equal(t, "t2", matched[0].target)

	require.True(t, rules.Unregister("c"))
	require.False(t, rules.Unregister("c"))
	require.Empty(t, rules.match("new", TriggerCompleted))
}

func TestTriggerFor(t *testing.T) {
	trigger, ok := triggerFor(history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{}))
	require.True(t, ok)
	require.Equal(t, TriggerCompleted, trigger)

	trigger, ok = triggerFor(history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{
		Error: &workflowerrors.Error{},
	}))
	require.True(t, ok)
	require.Equal(t, TriggerFailed, trigger)

	trigger, ok = triggerFor(history.NewWorkflowCancellationEvent(time.Now()))
	require.True(t, ok)
	require.Equal(t, TriggerCanceled, trigger)

	_, ok = triggerFor(history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{}))
	require.False(t, ok)
}

func TestHook_DispatchesMatchingRule(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target", Args: []any{"arg"}}))

	creator := &fakeCreator{}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), completedEvent("source", "source-1", nil))

	waitFor(t, time.Second, func() bool { return creator.len() == 1 })

	call := creator.last(t)
	require.Equal(t, "target", call.name)
	require.Equal(t, InstanceID("orders", "source-1"), call.options.InstanceID)
	require.Equal(t, core.QueueDefault, call.options.Queue)
	require.Len(t, call.inputs, 1)
}

func TestHook_IgnoresNonMatching(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target"}))

	creator := &fakeCreator{}
	h := newTestHook(rules, creator)
	defer h.Close()

	// Different workflow, non-terminal event, and non-matching trigger.
	h.WorkflowEvent(context.Background(), completedEvent("other", "x", nil))
	h.WorkflowEvent(context.Background(), &middleware.Event{
		Instance: core.NewWorkflowInstance("x", "e"), WorkflowName: "source",
		History: history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionStarted, &history.ExecutionStartedAttributes{}),
	})
	h.WorkflowEvent(context.Background(), canceledEvent("source", "x"))

	time.Sleep(20 * time.Millisecond)
	require.Zero(t, creator.len())
}

func TestHook_QueueFullAppliesBackpressure(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target"}))

	release := make(chan struct{})
	creator := &fakeCreator{fn: func(client.WorkflowInstanceOptions, string) (*workflow.Instance, error) {
		<-release
		return core.NewWorkflowInstance("target", "exec"), nil
	}}

	h := newHook(rules)
	h.create = creator
	h.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h.workers = 1
	h.queueSize = 1
	h.jobs = make(chan job, 1)
	h.start()

	t.Cleanup(func() { h.Close() })
	t.Cleanup(func() { close(release) })

	// The single worker picks this up and blocks inside create.
	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	waitFor(t, time.Second, func() bool { return creator.len() == 1 })

	// Fills the one-slot queue.
	h.WorkflowEvent(context.Background(), completedEvent("source", "s2", nil))

	// A full queue must block (backpressure), not drop the hand-off.
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		h.WorkflowEvent(ctx, completedEvent("source", "s3", nil))
		close(returned)
	}()

	select {
	case <-returned:
		t.Fatal("a full chain queue must apply backpressure instead of dropping the hand-off")
	case <-time.After(50 * time.Millisecond):
	}

	// The event context ending releases the blocked dispatch.
	cancel()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("a canceled event context must release the blocked hand-off")
	}
}

func TestHook_FailedTrigger(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "compensate", Source: "source", Target: "target", Trigger: TriggerFailed}))

	creator := &fakeCreator{}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", &workflowerrors.Error{}))
	waitFor(t, time.Second, func() bool { return creator.len() == 1 })

	h.WorkflowEvent(context.Background(), completedEvent("source", "s2", nil))
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, 1, creator.len(), "successful completion must not fire a failed chain")
}

func TestHook_CanceledTrigger(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "cleanup", Source: "source", Target: "target", Trigger: TriggerCanceled}))

	creator := &fakeCreator{}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), canceledEvent("source", "s1"))
	waitFor(t, time.Second, func() bool { return creator.len() == 1 })
}

func TestHook_AlreadyExistsIsSuccess(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target"}))

	creator := &fakeCreator{fn: func(client.WorkflowInstanceOptions, string) (*workflow.Instance, error) {
		return nil, engine.ErrInstanceAlreadyExists
	}}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	waitFor(t, time.Second, func() bool { return creator.len() == 1 })

	time.Sleep(20 * time.Millisecond)
	require.Equal(t, 1, creator.len(), "must not retry when the target already exists")
}

func TestHook_RetriesUntilSuccess(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target", MaxAttempts: 5}))

	var calls atomic.Int32
	creator := &fakeCreator{fn: func(client.WorkflowInstanceOptions, string) (*workflow.Instance, error) {
		if calls.Add(1) < 3 {
			return nil, errors.New("transient")
		}
		return core.NewWorkflowInstance("x", "e"), nil
	}}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	waitFor(t, 2*time.Second, func() bool { return calls.Load() >= 3 })

	time.Sleep(20 * time.Millisecond)
	require.Equal(t, int32(3), calls.Load(), "must stop retrying after success")
}

func TestHook_GivesUpAfterMaxAttempts(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target", MaxAttempts: 3}))

	creator := &fakeCreator{fn: func(client.WorkflowInstanceOptions, string) (*workflow.Instance, error) {
		return nil, errors.New("permanent")
	}}
	h := newTestHook(rules, creator)
	defer h.Close()

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	waitFor(t, 2*time.Second, func() bool { return creator.len() >= 3 })

	time.Sleep(20 * time.Millisecond)
	require.Equal(t, 3, creator.len())
}

func TestHook_CloseStopsDispatch(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target"}))

	creator := &fakeCreator{}
	h := newTestHook(rules, creator)
	require.NoError(t, h.Close())

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, creator.len())
}

func newTestHook(rules *Rules, creator instanceCreator) *Hook {
	h := newHook(rules)
	h.create = creator
	h.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h.retryBase = time.Millisecond
	h.retryMax = 2 * time.Millisecond
	h.workers = 2
	h.start()
	return h
}

// TestWithQueueSizeAppliesBeforeStart verifies the option sizes the queue that
// the workers actually read (it used to be applied after the channel was made).
func TestWithQueueSizeAppliesBeforeStart(t *testing.T) {
	rules := NewRules(nil)

	mb := &mockbackend.MockBackend{}
	mb.On("Options").Return(engine.ApplyOptions())

	h := NewHook(mb, rules, WithQueueSize(2))
	t.Cleanup(func() { _ = h.Close() })

	require.Equal(t, 2, cap(h.jobs), "WithQueueSize must size the worker queue")
}

// TestCloseDeliversQueuedHandoffs verifies Close no longer drops hand-offs that
// were queued before shutdown: each gets one attempt.
func TestCloseDeliversQueuedHandoffs(t *testing.T) {
	rules := NewRules(nil)
	require.NoError(t, rules.Register(ChainSpec{ID: "orders", Source: "source", Target: "target"}))

	creator := &fakeCreator{}
	h := newHook(rules)
	h.create = creator
	h.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h.workers = 0 // queue only, so Close must drain synchronously
	h.start()

	h.WorkflowEvent(context.Background(), completedEvent("source", "s1", nil))
	require.Zero(t, creator.len(), "no worker should have run yet")

	require.NoError(t, h.Close())
	require.Equal(t, 1, creator.len(), "a queued hand-off must be attempted during Close")
}

func completedEvent(workflowName, instanceID string, err *workflowerrors.Error) *middleware.Event {
	return &middleware.Event{
		Instance:     core.NewWorkflowInstance(instanceID, "exec"),
		WorkflowName: workflowName,
		History: history.NewHistoryEvent(1, time.Now(), history.EventType_WorkflowExecutionFinished, &history.ExecutionCompletedAttributes{
			Error: err,
		}),
	}
}

func canceledEvent(workflowName, instanceID string) *middleware.Event {
	return &middleware.Event{
		Instance:     core.NewWorkflowInstance(instanceID, "exec"),
		WorkflowName: workflowName,
		History:      history.NewWorkflowCancellationEvent(time.Now()),
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}

type creatorCall struct {
	options client.WorkflowInstanceOptions
	name    string
	inputs  []payload.Payload
}

type fakeCreator struct {
	mu    sync.Mutex
	calls []creatorCall
	fn    func(client.WorkflowInstanceOptions, string) (*workflow.Instance, error)
}

func (f *fakeCreator) CreateWorkflowInstanceWithInputs(
	_ context.Context, options client.WorkflowInstanceOptions, workflowName string, inputs []payload.Payload,
) (*workflow.Instance, error) {
	f.mu.Lock()
	f.calls = append(f.calls, creatorCall{options: options, name: workflowName, inputs: inputs})
	f.mu.Unlock()

	if f.fn != nil {
		return f.fn(options, workflowName)
	}
	return core.NewWorkflowInstance(options.InstanceID, "exec"), nil
}

func (f *fakeCreator) len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeCreator) last(t *testing.T) creatorCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.calls)
	return f.calls[len(f.calls)-1]
}
