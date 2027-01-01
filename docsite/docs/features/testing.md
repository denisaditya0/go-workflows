---
title: Testing
description: WorkflowTester with mock clock, activity mocks, and queue delays
---

# Testing

go-workflows includes a testing package so workflows run in tests deterministically and instantly.

## Testing workflows

```go
func TestWorkflow(t *testing.T) {
	tester := tester.NewWorkflowTester[int](Workflow1)

	// Mock two activities
	tester.OnActivity(Activity1, mock.Anything, 35, 12).Return(47, nil)
	tester.OnActivity(Activity2, mock.Anything, mock.Anything, mock.Anything).Return(12, nil)

	// Run workflow with inputs
	tester.Execute(context.Background(), "Hello world")

	// Workflows always run to completion, or time-out
	require.True(t, tester.WorkflowFinished())

	wr, werr := tester.WorkflowResult()
	require.Equal(t, 59, wr)
	require.Empty(t, werr)

	// Ensure any expectations set for activity or sub-workflow mocks were met
	tester.AssertExpectations(t)
}
```

Key properties:

- **Timers are fired automatically** by advancing a mock workflow clock, so timer-heavy workflows test in milliseconds.
- You can register **callbacks at specific times** (in mock-clock time). Callbacks can send signals, cancel workflows, and more.

## Testing activities

Activities can be tested like any other function. If the activity uses its context (for example `activity.Logger`), provide a test context with `tester.WithActivityTestState`:

```go
func Activity(ctx context.Context, a int, b int) (int, error) {
	activity.Logger(ctx).Debug("Activity is called", "a", a)

	return a + b, nil
}

func TestActivity(t *testing.T) {
	ctx := tester.WithActivityTestState(context.Background(), "activityID", "instanceID", nil)

	r, err := Activity(ctx, 35, 12)
	require.Equal(t, 47, r)
	require.NoError(t, err)
}
```

## Simulating a backed-up queue

Activities are dispatched immediately in the tester, so `ScheduleToStartTimeout` never fires on its own. Use `tester.WithActivityQueueDelay` to simulate a slow or backed-up queue:

```go
tester := tester.NewWorkflowTester[string](wf, tester.WithActivityQueueDelay(2*time.Minute))
```

## Workflow registration in tests

The tester resolves registered names the same way workers do — see the [workflow-registration sample](../samples/index.md#workflow-registration) for custom names and options.

## Related

- [Timers](timers.md) — mock-clock behavior
- [Timeouts & Heartbeats](timeouts-heartbeats.md) — `WithActivityQueueDelay`
