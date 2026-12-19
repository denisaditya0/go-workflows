package workerengine

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/core"
	"github.com/stretchr/testify/require"
)

// dueTaskWorker reports a fixed next-due time on top of the mock task worker.
type dueTaskWorker struct {
	mockTaskWorker
	due time.Time
}

func (w *dueTaskWorker) nextDue(context.Context, []core.Queue) (time.Time, error) {
	return w.due, nil
}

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

// TestIdleWakeWaitUsesDueHint verifies an idle poller wakes at the backend's
// next due time instead of sleeping out the full backoff. Without this a timer
// scheduled 250ms out would wait for up to MaxPollingInterval.
func TestIdleWakeWaitUsesDueHint(t *testing.T) {
	w := newIdleTestWorker(&dueTaskWorker{due: time.Now().Add(250 * time.Millisecond)}, 30*time.Second)

	got := w.idleWakeWait(context.Background(), 30*time.Second)
	require.Greater(t, got, 100*time.Millisecond, "wait should follow the due time")
	require.LessOrEqual(t, got, 300*time.Millisecond, "wait should not exceed the due time")
}

// TestIdleWakeWaitWithoutBackoffSkipsHint verifies a fixed poll interval (no
// backoff) does not pay for the extra due-time query: the interval already
// bounds the delay.
func TestIdleWakeWaitWithoutBackoffSkipsHint(t *testing.T) {
	w := newIdleTestWorker(&dueTaskWorker{due: time.Now().Add(time.Millisecond)}, 0)

	require.Equal(t, 200*time.Millisecond, w.idleWakeWait(context.Background(), 200*time.Millisecond))
}

// TestIdleWakeWaitUsesRateLimitToken verifies a throttled queue waits for its
// next token instead of the idle backoff.
func TestIdleWakeWaitUsesRateLimitToken(t *testing.T) {
	w := newIdleTestWorker(&tokenTaskWorker{wait: 40 * time.Millisecond}, 30*time.Second)

	require.Equal(t, 40*time.Millisecond, w.idleWakeWait(context.Background(), 30*time.Second))
}

// TestIdleWakeWaitFloor verifies a due time in the past cannot turn the poller
// into a hot loop.
func TestIdleWakeWaitFloor(t *testing.T) {
	w := newIdleTestWorker(&dueTaskWorker{due: time.Now().Add(-time.Second)}, 30*time.Second)

	require.Equal(t, minIdleWait, w.idleWakeWait(context.Background(), time.Second))
}

// TestIdleWakeWaitNeverLengthens verifies the hint is a lower bound only: a due
// time beyond the backoff keeps the backoff.
func TestIdleWakeWaitNeverLengthens(t *testing.T) {
	w := newIdleTestWorker(&dueTaskWorker{due: time.Now().Add(time.Minute)}, 30*time.Second)

	require.Equal(t, 2*time.Second, w.idleWakeWait(context.Background(), 2*time.Second))
}

// duePollWorker always reports an empty poll and a fixed next-due time, and
// counts how often the poller asked for work.
type duePollWorker struct {
	polls atomic.Int32
	due   time.Time
}

func (w *duePollWorker) Start(context.Context, []core.Queue) error { return nil }

func (w *duePollWorker) Get(context.Context, []core.Queue) (*testTask, error) {
	w.polls.Add(1)
	return nil, nil
}

func (w *duePollWorker) GetBatch(context.Context, []core.Queue, int) ([]*testTask, error) {
	return nil, nil
}

func (w *duePollWorker) Extend(context.Context, *testTask) error { return nil }

func (w *duePollWorker) Execute(context.Context, *testTask) (*testResult, error) {
	return nil, nil
}

func (w *duePollWorker) Complete(context.Context, *testResult, *testTask) error { return nil }

func (w *duePollWorker) nextDue(context.Context, []core.Queue) (time.Time, error) {
	return w.due, nil
}

// TestWorker_PollerWakesAtDueTime verifies the wiring end to end: with a one
// second poll interval the first empty poll backs off to two seconds, but a due
// hint 120ms out must wake the poller long before that.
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
		"the poller should wake at the due time instead of sleeping out the backoff")
}
