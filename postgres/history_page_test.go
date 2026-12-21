package postgres

import (
	"context"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Test_PostgresBackend_GetWorkflowInstanceHistoryPage verifies the bounded,
// keyset history read used by diag/dashboard.
func Test_PostgresBackend_GetWorkflowInstanceHistoryPage(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	inst := core.NewWorkflowInstance("hist-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, inst, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Name: "wf", Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	events := []*history.Event{
		history.NewHistoryEvent(2, time.Now(), history.EventType_WorkflowTaskStarted, &history.WorkflowTaskStartedAttributes{}),
		history.NewHistoryEvent(3, time.Now(), history.EventType_WorkflowTaskStarted, &history.WorkflowTaskStartedAttributes{}),
		history.NewHistoryEvent(4, time.Now(), history.EventType_WorkflowTaskStarted, &history.WorkflowTaskStartedAttributes{}),
	}
	if err := insertHistoryEvents(ctx, tx, inst, events); err != nil {
		_ = tx.Rollback()
		t.Fatalf("inserting history: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	page1, err := b.GetWorkflowInstanceHistoryPage(ctx, inst, nil, 2)
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	if len(page1) != 2 || page1[0].SequenceID != 2 || page1[1].SequenceID != 3 {
		t.Fatalf("page 1 = %v, want sequences [2 3]", page1)
	}

	after := page1[len(page1)-1].SequenceID
	page2, err := b.GetWorkflowInstanceHistoryPage(ctx, inst, &after, 2)
	if err != nil {
		t.Fatalf("page 2: %v", err)
	}
	if len(page2) != 1 || page2[0].SequenceID != 4 {
		t.Fatalf("page 2 = %v, want sequence [4]", page2)
	}

	all, err := b.GetWorkflowInstanceHistory(ctx, inst, nil)
	if err != nil {
		t.Fatalf("full history: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("full history = %d events, want 3", len(all))
	}
}
