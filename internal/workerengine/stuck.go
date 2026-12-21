package workerengine

import (
	"sync/atomic"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
)

// StuckTask describes a task that was detected as stuck.
type StuckTask struct {
	Kind                   string
	InstanceID             string
	ExecutionID            string
	TaskID                 string
	Queue                  core.Queue
	Reason                 string
	Duration               time.Duration
	ReplacementGranted     bool
	MaxReplacementsReached bool
}

// taskRun carries per-dispatch state for stuck detection and slot replacement.
type taskRun struct {
	started            time.Time
	grantReplacement   func() (granted, capped bool)
	replacementGranted atomic.Bool
}

func (r *taskRun) tryReplaceSlot() (granted, capped bool) {
	granted, capped = r.grantReplacement()
	if granted {
		r.replacementGranted.Store(true)
	}
	return granted, capped
}

func describeTask(task any) StuckTask {
	var info StuckTask

	switch t := task.(type) {
	case *engine.WorkflowTask:
		info.Kind = "workflow"
		if t.WorkflowInstance != nil {
			info.InstanceID = t.WorkflowInstance.InstanceID
			info.ExecutionID = t.WorkflowInstance.ExecutionID
		}
		info.TaskID = t.ID
		info.Queue = t.Queue
	case *engine.ActivityTask:
		info.Kind = "activity"
		if t.WorkflowInstance != nil {
			info.InstanceID = t.WorkflowInstance.InstanceID
			info.ExecutionID = t.WorkflowInstance.ExecutionID
		}
		info.TaskID = t.ActivityID
		info.Queue = t.Queue
	default:
		info.Kind = "task"
	}

	return info
}

// grantReplacementSlot frees a stuck task's slot early (via releaseSlot) so a
// replacement task can be dispatched, as long as the configured cap allows.
// A granted replacement must be balanced by decrementing stuckReplacements when
// the stuck task finishes.
func (w *Worker[Task, TaskResult]) grantReplacementSlot(releaseSlot func()) (granted, capped bool) {
	limit := w.options.MaxStuckReplacements
	if limit <= 0 {
		return false, false
	}

	for {
		cur := w.stuckReplacements.Load()
		if cur >= int32(limit) {
			return false, true
		}
		if w.stuckReplacements.CompareAndSwap(cur, cur+1) {
			releaseSlot()
			return true, false
		}
	}
}

func (w *Worker[Task, TaskResult]) reportStuckTask(info StuckTask) {
	if w.metrics != nil {
		w.metrics.Counter(metrickeys.TaskStuck, metrics.Tags{
			metrickeys.Kind:        info.Kind,
			metrickeys.StuckReason: info.Reason,
		}, 1)
	}

	if info.MaxReplacementsReached {
		w.logger.Error("task stuck and replacement slot cap reached; restart recommended",
			"kind", info.Kind,
			"task_id", info.TaskID,
			"instance_id", info.InstanceID,
			"execution_id", info.ExecutionID,
			"queue", info.Queue,
			"reason", info.Reason,
			"duration", info.Duration,
			"max_stuck_replacements", w.options.MaxStuckReplacements)
	} else {
		w.logger.Warn("task marked stuck",
			"kind", info.Kind,
			"task_id", info.TaskID,
			"instance_id", info.InstanceID,
			"execution_id", info.ExecutionID,
			"queue", info.Queue,
			"reason", info.Reason,
			"duration", info.Duration,
			"replacement_granted", info.ReplacementGranted)
	}

	handler := w.options.TaskStuckHandler
	if handler == nil {
		return
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				w.logger.Error("TaskStuckHandler panicked", "panic", r, "task_id", info.TaskID)
			}
		}()
		handler(info)
	}()
}
