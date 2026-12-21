package postgres

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Test_PostgresBackend_GetWorkflowInstanceTerminalEvent verifies the single-event
// result read returns the promoted result (which is stripped from the stored history
// blob), so GetWorkflowResult can avoid loading the full history.
func Test_PostgresBackend_GetWorkflowInstanceTerminalEvent(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("terminal-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
	if err != nil {
		t.Fatalf("getting task: %v", err)
	}
	if task == nil {
		t.Fatal("expected a workflow task")
		return
	}

	result, err := converter.DefaultConverter.To(42)
	if err != nil {
		t.Fatal(err)
	}

	finished := history.NewHistoryEvent(task.LastSequenceID+1, time.Now(),
		history.EventType_WorkflowExecutionFinished,
		&history.ExecutionCompletedAttributes{Result: result})

	if err := b.CompleteWorkflowTask(ctx, task, core.WorkflowInstanceStateFinished, []*history.Event{finished}, nil, nil, nil); err != nil {
		t.Fatalf("completing task: %v", err)
	}

	event, err := b.GetWorkflowInstanceTerminalEvent(ctx, instance)
	if err != nil {
		t.Fatalf("terminal event: %v", err)
	}
	if event == nil {
		t.Fatal("expected a terminal event")
		return
	}
	if event.Type != history.EventType_WorkflowExecutionFinished {
		t.Fatalf("type = %v, want Finished", event.Type)
	}

	attrs, ok := event.Attributes.(*history.ExecutionCompletedAttributes)
	if !ok {
		t.Fatalf("unexpected attributes type %T", event.Attributes)
	}
	if attrs.Error != nil {
		t.Fatalf("unexpected error: %v", attrs.Error)
	}

	var got int
	if err := converter.DefaultConverter.From(attrs.Result, &got); err != nil {
		t.Fatalf("converting result: %v", err)
	}
	if got != 42 {
		t.Fatalf("result = %d, want 42", got)
	}
}
