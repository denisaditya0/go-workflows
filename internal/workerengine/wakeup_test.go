package workerengine

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/internal/pollwait"
	"github.com/stretchr/testify/require"
)

// tokenTaskWorker reports a fixed rate-limit wait on top of the mock task worker.
type tokenTaskWorker struct {
	mockTaskWorker
	wait time.Duration
}

func (w *tokenTaskWorker) nextTokenWait([]core.Queue, time.Time) time.Duration {
	return w.wait
}

func newIdleTestWorker(tw TaskWorker[testTask, testResult], maxPolling time.Duration) *Worker[testTask, testResult] {
	return &Worker[testTask, testResult]{
		tw: tw,
		options: &WorkerOptions{
			Queues:             []core.Queue{core.QueueDefault},
			MaxPollingInterval: maxPolling,
		},
		logger: slog.Default(),
	}
}

// TestIdleDeadlineUsesDueHint verifies an idle poller wakes at the claim's next
// due time instead of sleeping out the full rescan budget.
func TestIdleDeadlineUsesDueHint(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	got := w.idleDeadline(30*time.Second, time.Now().Add(250*time.Millisecond))
	require.Greater(t, got, 100*time.Millisecond, "wait should follow the due time")
	require.LessOrEqual(t, got, 300*time.Millisecond, "wait should not exceed the due time")
}

// TestIdleDeadlineWithoutBackoffSkipsHint verifies a fixed poll interval (no
// rescan budget) ignores the hint: the interval already bounds the delay.
func TestIdleDeadlineWithoutBackoffSkipsHint(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 0)

	got := w.idleDeadline(200*time.Millisecond, time.Now().Add(time.Millisecond))
	require.Equal(t, 200*time.Millisecond, got)
}

// TestIdleDeadlineUsesRateLimitToken verifies a throttled queue waits for its
// next token instead of the idle budget.
func TestIdleDeadlineUsesRateLimitToken(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{wait: 40 * time.Millisecond}, 30*time.Second)

	require.Equal(t, 40*time.Millisecond, w.idleDeadline(30*time.Second, time.Time{}))
}

// TestIdleDeadlineFloor verifies a due time in the past cannot turn the poller
// into a hot loop.
func TestIdleDeadlineFloor(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	got := w.idleDeadline(time.Second, time.Now().Add(-time.Second))
	require.Equal(t, pollwait.MinWait, got)
}

// TestIdleDeadlineNeverLengthens verifies the hint is a lower bound only: a due
// time beyond the budget keeps the budget.
func TestIdleDeadlineNeverLengthens(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	got := w.idleDeadline(2*time.Second, time.Now().Add(time.Minute))
	require.Equal(t, 2*time.Second, got)
}

// TestAwaitIdleNotified verifies a notification cuts an idle wait short and is
// reported so the caller resets its rescan budget.
func TestAwaitIdleNotified(t *testing.T) {
	ready := make(chan struct{}, 1)
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)
	w.ready = ready

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	go func() {
		time.Sleep(10 * time.Millisecond)
		ready <- struct{}{}
	}()

	start := time.Now()
	notified, alive := w.awaitIdle(context.Background(), timer, 30*time.Second, true, time.Time{})

	require.True(t, alive)
	require.True(t, notified)
	require.Less(t, time.Since(start), 5*time.Second, "the notification should win over the budget")
}

// TestAwaitIdleFailedPollKeepsBudget verifies a failed poll does not shorten the
// wait to the due hint: an outage must not turn into a hot loop.
func TestAwaitIdleFailedPollKeepsBudget(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	start := time.Now()
	notified, alive := w.awaitIdle(context.Background(), timer, 50*time.Millisecond, false, time.Now().Add(time.Millisecond))

	require.True(t, alive)
	require.False(t, notified)
	require.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond, "the hint must be ignored without tightening")
}

// TestAwaitIdleContextDone verifies cancellation ends the wait.
func TestAwaitIdleContextDone(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	notified, alive := w.awaitIdle(ctx, timer, time.Second, true, time.Time{})
	require.False(t, alive)
	require.False(t, notified)
}

// TestAwaitIdleZeroBudget verifies a disabled wait returns immediately.
func TestAwaitIdleZeroBudget(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{}, 30*time.Second)

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	notified, alive := w.awaitIdle(context.Background(), timer, 0, true, time.Time{})
	require.True(t, alive)
	require.False(t, notified)
}

// duePollWorker always returns an empty claim with a fixed next-due time, and
// counts how often the poller claimed.
type duePollWorker struct {
	polls atomic.Int32
	due   time.Time
}

// duePollWorker must satisfy the optional claimer seam the worker asserts for
// due-time wakeups; referencing it keeps the method from being reported unused.
var _ taskClaimer[testTask] = (*duePollWorker)(nil)

func (w *duePollWorker) claim(context.Context, []core.Queue, int) ([]*testTask, time.Time, error) {
	w.polls.Add(1)
	return nil, w.due, nil
}

func (w *duePollWorker) Start(context.Context, []core.Queue) error { return nil }

func (w *duePollWorker) Get(context.Context, []core.Queue) (*testTask, error) { return nil, nil }

func (w *duePollWorker) GetBatch(context.Context, []core.Queue, int) ([]*testTask, error) {
	return nil, nil
}

func (w *duePollWorker) Extend(context.Context, *testTask) error { return nil }

func (w *duePollWorker) Execute(context.Context, *testTask) (*testResult, error) {
	return nil, nil
}

func (w *duePollWorker) Complete(context.Context, *testResult, *testTask) error { return nil }

// failingTaskWorker fails every claim and counts attempts.
type failingTaskWorker struct {
	claims atomic.Int32
}

func (w *failingTaskWorker) Start(context.Context, []core.Queue) error { return nil }

func (w *failingTaskWorker) Get(context.Context, []core.Queue) (*testTask, error) {
	w.claims.Add(1)
	return nil, errors.New("database is down")
}

func (w *failingTaskWorker) GetBatch(context.Context, []core.Queue, int) ([]*testTask, error) {
	return nil, nil
}

func (w *failingTaskWorker) Extend(context.Context, *testTask) error { return nil }

func (w *failingTaskWorker) Execute(context.Context, *testTask) (*testResult, error) {
	return nil, nil
}

func (w *failingTaskWorker) Complete(context.Context, *testResult, *testTask) error { return nil }

// TestWorker_PollErrorsBackOff verifies a sustained poll failure grows the
// rescan budget like an idle poll. Without it a database outage retries every
// poller at the base interval.
func TestWorker_PollErrorsBackOff(t *testing.T) {
	tw := &failingTaskWorker{}

	w := NewWorker[testTask, testResult](createMockBackend(), tw, &WorkerOptions{
		Pollers:            1,
		PollingInterval:    5 * time.Millisecond,
		MaxPollingInterval: 40 * time.Millisecond,
		Queues:             []core.Queue{core.QueueDefault},
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	require.NoError(t, w.Start(ctx))

	// 5ms base with 2x growth capped at 40ms gives ~10 attempts in 300ms;
	// without backoff it would be ~60.
	time.Sleep(300 * time.Millisecond)

	require.Less(t, tw.claims.Load(), int32(20), "errors must grow the rescan budget instead of hammering")
}

// TestWorker_PollerWakesAtDueTime verifies the wiring end to end: with a one
// second poll interval the first empty poll backs off to two seconds, but the
// claim's next due time (120ms out) must wake the poller long before that.
func TestWorker_PollerWakesAtDueTime(t *testing.T) {
	tw := &duePollWorker{due: time.Now().Add(120 * time.Millisecond)}

	w := NewWorker[testTask, testResult](createMockBackend(), tw, &WorkerOptions{
		Pollers:            1,
		PollingInterval:    time.Second,
		MaxPollingInterval: 30 * time.Second,
		Queues:             []core.Queue{core.QueueDefault},
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	require.NoError(t, w.Start(ctx))

	require.Eventually(t, func() bool { return tw.polls.Load() >= 2 }, time.Second, 10*time.Millisecond,
		"the poller should wake at the due time instead of sleeping out the budget")
}
