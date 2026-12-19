package backend

import (
	"context"
	"time"

	"github.com/denisaditya0/go-workflows/workflow"
)

// TaskNotifier is implemented by backends that can signal when new work may be
// available, so workers can poll immediately instead of waiting for the next poll
// interval.
//
// It is advisory: workers still poll periodically as a fallback. A backends sends
// the signal when inserted work is claimable right away; work that becomes
// claimable later (a future timer, a retry sleep) is not signalled, because the
// wake-up would find nothing. Workers covering that gap with
// WorkflowTaskDueReporter/ActivityTaskDueReporter sleep exactly until the work
// becomes claimable. Backends that do not signal simply never send on the
// channel.
type TaskNotifier interface {
	// TaskReady returns a channel that receives coalesced signals when new work may
	// be available. The channel is never closed; a nil channel means notifications
	// are disabled.
	TaskReady() <-chan struct{}
}

// WorkflowTaskDueReporter is implemented by backends that can report when the
// next workflow task may become claimable on the given queues.
//
// Workers use it to sleep exactly until that moment instead of the idle poll
// backoff. Without it, a future timer, a retry sleep, or an expired lease waits
// for the next poll, which adaptive backoff can push out to MaxPollingInterval
// (30s by default when notifications are enabled).
//
// It is advisory: the returned time is the earliest moment a claim might
// succeed, and a zero time means no future work is visible.
type WorkflowTaskDueReporter interface {
	NextWorkflowTaskDue(ctx context.Context, queues []workflow.Queue) (time.Time, error)
}

// ActivityTaskDueReporter is the activity counterpart of
// WorkflowTaskDueReporter. It reports when the next activity lease expires so a
// reclaimed activity is not delayed by the idle backoff.
type ActivityTaskDueReporter interface {
	NextActivityTaskDue(ctx context.Context, queues []workflow.Queue) (time.Time, error)
}
