package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// Test_PostgresBackend_GetWorkflowTasks_Batch verifies that a single claim returns
// up to the requested number of distinct tasks, locks them, and leaves the rest for
// the next poll.
func Test_PostgresBackend_GetWorkflowTasks_Batch(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()
	queues := []workflow.Queue{workflow.QueueDefault}

	const n = 5
	created := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("batch-%s-%d", uuid.New().String(), i)
		created[id] = struct{}{}

		inst := core.NewWorkflowInstance(id, uuid.New().String())
		if err := b.CreateWorkflowInstance(ctx, inst, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
		)); err != nil {
			t.Fatalf("creating instance %s: %v", id, err)
		}
	}

	first, err := b.GetWorkflowTasks(ctx, queues, 3)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if len(first) != 3 {
		t.Fatalf("first claim returned %d tasks, want 3", len(first))
	}

	seen := make(map[string]struct{}, len(first))
	for _, task := range first {
		if _, ok := created[task.WorkflowInstance.InstanceID]; !ok {
			t.Fatalf("claimed unknown instance %q", task.WorkflowInstance.InstanceID)
		}
		if _, dup := seen[task.WorkflowInstance.InstanceID]; dup {
			t.Fatalf("instance %q claimed twice in one batch", task.WorkflowInstance.InstanceID)
		}
		seen[task.WorkflowInstance.InstanceID] = struct{}{}

		if len(task.NewEvents) == 0 {
			t.Fatalf("instance %q has no new events", task.WorkflowInstance.InstanceID)
		}
	}

	second, err := b.GetWorkflowTasks(ctx, queues, 10)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(second) != n-len(first) {
		t.Fatalf("second claim returned %d tasks, want %d", len(second), n-len(first))
	}

	third, err := b.GetWorkflowTasks(ctx, queues, 10)
	if err != nil {
		t.Fatalf("third claim: %v", err)
	}
	if len(third) != 0 {
		t.Fatalf("third claim returned %d tasks, want 0 (all locked)", len(third))
	}

	var locked int
	if err := b.db.QueryRowContext(ctx,
		"SELECT count(*) FROM instances WHERE locked_until IS NOT NULL",
	).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if locked != n {
		t.Fatalf("locked instances = %d, want %d", locked, n)
	}
}

// Test_PostgresBackend_GetWorkflowTasks_BatchRescue verifies that the batch claim
// path counts expired-lock rescues and quarantines at the configured threshold.
func Test_PostgresBackend_GetWorkflowTasks_BatchRescue(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	const maxAttempts = 2
	b := newPoisonBackend(t, maxAttempts)
	ctx := context.Background()
	queues := []workflow.Queue{workflow.QueueDefault}

	inst := core.NewWorkflowInstance("rescue-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, inst, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	claim := func() *engine.WorkflowTask {
		t.Helper()
		tasks, err := b.GetWorkflowTasks(ctx, queues, 5)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		if len(tasks) != 1 {
			t.Fatalf("claim returned %d tasks, want 1", len(tasks))
		}
		return tasks[0]
	}
	expireLock := func() {
		t.Helper()
		if _, err := b.db.ExecContext(ctx,
			`UPDATE instances SET locked_until = now() - interval '1 second' WHERE instance_id = $1 AND execution_id = $2`,
			inst.InstanceID, inst.ExecutionID,
		); err != nil {
			t.Fatalf("expiring lock: %v", err)
		}
	}

	// First claim takes a NULL lock: no rescue counted.
	if task := claim(); task.Quarantined {
		t.Fatal("first claim should not be quarantined")
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		expireLock()
		task := claim()
		if wantQuarantine := attempt >= maxAttempts; task.Quarantined != wantQuarantine {
			t.Fatalf("attempt %d: Quarantined=%v, want %v", attempt, task.Quarantined, wantQuarantine)
		}
	}
}
