package tester

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/v2/activity"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func Test_Activity_Long(t *testing.T) {
	activity1 := func() (string, error) {
		return "activity", nil
	}

	wf := func(ctx workflow.Context) (string, error) {
		tctx, cancel := workflow.WithCancel(ctx)

		var r string
		var err error

		workflow.Select(ctx,
			// Fire timer before `activity1` completes
			workflow.Await(workflow.ScheduleTimer(tctx, time.Millisecond*100), func(ctx workflow.Context, f workflow.Future[any]) {
				// Timer fired
				r = "timer"
			}),
			workflow.Await(
				workflow.ExecuteActivity[string](
					ctx, workflow.DefaultActivityOptions, activity1),
				func(ctx workflow.Context, f workflow.Future[string]) {
					cancel() // cancel timer
					r, err = f.Get(ctx)
				}),
		)

		if err != nil {
			return "", err
		}

		return r, nil
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))

	tester.OnActivity(activity1).Run(func(args mock.Arguments) {
		time.Sleep(200 * time.Millisecond)
	}).Return("activity", nil)

	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	wr, _ := tester.WorkflowResult()
	require.Equal(t, "timer", wr)
	tester.AssertExpectations(t)
}

func Test_Activity_ScheduleToClose_CompletesInTime(t *testing.T) {
	activity1 := func() (string, error) {
		return "activity", nil
	}

	wf := func(ctx workflow.Context) (string, error) {
		options := workflow.ActivityOptions{
			RetryOptions:           workflow.DefaultRetryOptions,
			ScheduleToCloseTimeout: time.Minute,
		}

		return workflow.ExecuteActivity[string](ctx, options, activity1).Get(ctx)
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))
	tester.OnActivity(activity1).Return("activity", nil)

	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	wr, werr := tester.WorkflowResult()
	require.NoError(t, werr)
	require.Equal(t, "activity", wr)
}

func Test_Activity_ScheduleToClose_TimesOut(t *testing.T) {
	wf := func(ctx workflow.Context) (string, error) {
		options := workflow.ActivityOptions{
			RetryOptions:           workflow.DefaultRetryOptions,
			ScheduleToCloseTimeout: 50 * time.Millisecond,
		}

		return workflow.ExecuteActivity[string](ctx, options, scheduleToCloseSlowActivity).Get(ctx)
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*5))
	// Run the real activity (not a mock) so the executor's deadline enforcement
	// applies; it sleeps far longer than the 50ms budget.
	require.NoError(t, tester.Registry().RegisterActivity(scheduleToCloseSlowActivity))

	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	_, werr := tester.WorkflowResult()
	require.Error(t, werr)
	require.Contains(t, werr.Error(), "timeout")
}

func scheduleToCloseSlowActivity() (string, error) {
	time.Sleep(300 * time.Millisecond)
	return "activity", nil
}

func Test_Activity_ScheduleToStartTimeout(t *testing.T) {
	wf := func(ctx workflow.Context) (string, error) {
		options := workflow.ActivityOptions{
			RetryOptions:           workflow.RetryOptions{MaxAttempts: 1},
			ScheduleToStartTimeout: time.Minute,
		}

		return workflow.ExecuteActivity[string](ctx, options, scheduleToStartActivity).Get(ctx)
	}

	t.Run("waited too long", func(t *testing.T) {
		tester := NewWorkflowTester[string](wf,
			WithTestTimeout(time.Second*3),
			WithActivityQueueDelay(2*time.Minute),
		)
		require.NoError(t, tester.Registry().RegisterActivity(scheduleToStartActivity))

		tester.Execute(context.Background())

		require.True(t, tester.WorkflowFinished())
		_, werr := tester.WorkflowResult()
		require.Error(t, werr)
		require.Contains(t, werr.Error(), "schedule-to-start")
	})

	t.Run("started immediately", func(t *testing.T) {
		tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))
		require.NoError(t, tester.Registry().RegisterActivity(scheduleToStartActivity))

		tester.Execute(context.Background())

		require.True(t, tester.WorkflowFinished())
		wr, werr := tester.WorkflowResult()
		require.NoError(t, werr)
		require.Equal(t, "activity", wr)
	})
}

func scheduleToStartActivity() (string, error) {
	return "activity", nil
}

func Test_Activity_RaceWithSignal(t *testing.T) {
	activity1 := func() (string, error) {
		return "activity", nil
	}

	wf := func(ctx workflow.Context) (string, error) {
		var r string
		var err error

		workflow.Select(ctx,
			workflow.Await(
				workflow.ExecuteActivity[string](
					ctx, workflow.DefaultActivityOptions, activity1),
				func(ctx workflow.Context, f workflow.Future[string]) {
					r, err = f.Get(ctx)
				}),
			workflow.Receive(
				workflow.NewSignalChannel[any](ctx, "signal"),
				func(ctx workflow.Context, signal any, ok bool) {
					r = "signal"
				}),
		)

		if err != nil {
			return "", err
		}

		return r, nil
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))

	tester.OnActivity(activity1).Run(func(args mock.Arguments) {
		time.Sleep(200 * time.Millisecond)
	}).Return("activity", nil)

	tester.ScheduleCallback(time.Millisecond*100, func() {
		tester.SignalWorkflow("signal", "stop")
	})

	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	wr, _ := tester.WorkflowResult()
	require.Equal(t, "signal", wr)
	tester.AssertExpectations(t)
}

func Test_Activity_WithLogger(t *testing.T) {
	activity1 := func(ctx context.Context) (string, error) {
		activity.Logger(ctx).Debug("hello from test")

		return "activity", nil
	}

	wf := func(ctx workflow.Context) error {
		workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, activity1).Get(ctx)

		return nil
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))

	tester.Registry().RegisterActivity(activity1)

	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	tester.AssertExpectations(t)
}

func Test_Activity_Panic(t *testing.T) {
	activity1 := func(ctx context.Context) (string, error) {
		panic("activity panic")
	}

	wf := func(ctx workflow.Context) error {
		_, err := workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, activity1).Get(ctx)
		return err
	}

	tester := NewWorkflowTester[string](wf, WithTestTimeout(time.Second*3))
	tester.Registry().RegisterActivity(activity1)
	tester.Execute(context.Background())

	require.True(t, tester.WorkflowFinished())
	var pe *workflow.PanicError
	_, err := tester.WorkflowResult()
	require.ErrorAs(t, err, &pe)
	tester.AssertExpectations(t)
}
