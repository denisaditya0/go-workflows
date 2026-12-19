package pollwait

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestWaiter(maxPolling time.Duration, extra func(time.Time) time.Duration) *Waiter {
	return &Waiter{
		Min:        MinWait,
		Max:        maxPolling,
		ExtraWait:  extra,
		Multiplier: 2,
	}
}

func TestWaitUsesDueHint(t *testing.T) {
	w := newTestWaiter(30*time.Second, nil)

	got := w.Wait(30*time.Second, true, time.Now().Add(250*time.Millisecond), time.Now())
	require.Greater(t, got, 100*time.Millisecond, "wait should follow the due time")
	require.LessOrEqual(t, got, 300*time.Millisecond, "wait should not exceed the due time")
}

func TestWaitWithoutBackoffSkipsDueHint(t *testing.T) {
	w := newTestWaiter(0, nil)

	got := w.Wait(200*time.Millisecond, true, time.Now().Add(time.Millisecond), time.Now())
	require.Equal(t, 200*time.Millisecond, got)
}

func TestWaitUsesExtraDeadline(t *testing.T) {
	w := newTestWaiter(30*time.Second, func(time.Time) time.Duration { return 40 * time.Millisecond })

	require.Equal(t, 40*time.Millisecond, w.Wait(30*time.Second, true, time.Time{}, time.Now()))
}

func TestWaitFloorAndNoLengthening(t *testing.T) {
	w := newTestWaiter(30*time.Second, nil)
	now := time.Now()

	require.Equal(t, MinWait, w.Wait(time.Second, true, now.Add(-time.Second), now))
	require.Equal(t, 2*time.Second, w.Wait(2*time.Second, true, now.Add(time.Minute), now))
}

func TestWaitDueCanExtend(t *testing.T) {
	w := newTestWaiter(time.Hour, nil)
	w.DueCanExtend = true
	now := time.Now()

	require.Equal(t, 30*time.Minute, w.Wait(time.Second, true, now.Add(30*time.Minute), now))
}

func TestWaitFailedPollKeepsBudget(t *testing.T) {
	w := newTestWaiter(30*time.Second, func(time.Time) time.Duration { return time.Millisecond })

	require.Equal(t, 50*time.Millisecond, w.Wait(50*time.Millisecond, false, time.Now().Add(time.Millisecond), time.Now()))
}

func TestNextBudgetGrowsAndCaps(t *testing.T) {
	w := newTestWaiter(2*time.Second, nil)

	require.Equal(t, 200*time.Millisecond, w.NextBudget(100*time.Millisecond))
	require.Equal(t, 2*time.Second, w.NextBudget(1600*time.Millisecond))
	require.Equal(t, 2*time.Second, w.NextBudget(2*time.Second))
}

func TestAwaitNotificationWins(t *testing.T) {
	ready := make(chan struct{}, 1)
	w := newTestWaiter(30*time.Second, nil)
	w.Ready = ready

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	go func() {
		time.Sleep(10 * time.Millisecond)
		ready <- struct{}{}
	}()

	start := time.Now()
	notified, alive := w.Await(context.Background(), timer, 30*time.Second, true, time.Time{})

	require.True(t, alive)
	require.True(t, notified)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestAwaitContextDone(t *testing.T) {
	w := newTestWaiter(30*time.Second, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	notified, alive := w.Await(ctx, timer, time.Second, true, time.Time{})
	require.False(t, notified)
	require.False(t, alive)
}

func TestAwaitZeroBudgetReturnsImmediately(t *testing.T) {
	w := newTestWaiter(30*time.Second, nil)
	w.Min = 0

	timer := time.NewTimer(time.Minute)
	defer timer.Stop()

	notified, alive := w.Await(context.Background(), timer, 0, false, time.Time{})
	require.False(t, notified)
	require.True(t, alive)
}
