package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func newPoisonBackend(t *testing.T, maxAttempts int) *postgresBackend {
	t.Helper()

	adminDB, err := sql.Open("pgx", fmt.Sprintf("host=localhost port=5432 user=%s password=%s dbname=postgres sslmode=disable", testUser, testPassword))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adminDB.Close() })

	dbName := "test_poison_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if _, err := adminDB.Exec("CREATE DATABASE " + dbName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adminDB.Exec("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)") })

	b := NewPostgresBackend("localhost", 5432, testUser, testPassword, dbName,
		WithBackendOptions(engine.WithMaxWorkflowTaskAttempts(maxAttempts)))
	t.Cleanup(func() { b.db.Close() })

	return b
}

// Test_PostgresBackend_RecordWorkflowTaskFailure verifies migration 000008's counter
// and the quarantine threshold used to stop retrying a poisoned workflow.
func Test_PostgresBackend_RecordWorkflowTaskFailure(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 3)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("poison-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	task := &engine.WorkflowTask{WorkflowInstance: instance}

	// Two failures stay below the threshold, the third quarantines.
	for i := 1; i <= 3; i++ {
		quarantined, err := b.RecordWorkflowTaskFailure(ctx, task)
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		if wantQuarantine := i >= 3; quarantined != wantQuarantine {
			t.Fatalf("failure %d: quarantined=%v, want %v", i, quarantined, wantQuarantine)
		}
	}

	var count int
	if err := b.db.QueryRowContext(ctx,
		"SELECT task_failure_count FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("task_failure_count = %d, want 3", count)
	}
}

// Test_PostgresBackend_QuarantineMarksInstance verifies that completing a quarantined
// task (task.Quarantined = true) persists the marker and keeps the failure count, while
// an ordinary active completion resets the consecutive-failure counter to zero.
func Test_PostgresBackend_QuarantineMarksInstance(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 3)
	ctx := context.Background()

	create := func(id string) *core.WorkflowInstance {
		inst := core.NewWorkflowInstance(id, uuid.New().String())
		if err := b.CreateWorkflowInstance(ctx, inst, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
		)); err != nil {
			t.Fatalf("creating instance: %v", err)
		}
		return inst
	}

	getTask := func() *engine.WorkflowTask {
		task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
		if err != nil {
			t.Fatalf("getting task: %v", err)
		}
		if task == nil {
			t.Fatal("expected a workflow task")
		}
		return task
	}

	// --- Quarantine path ---
	poisoned := create("poison")
	task := getTask()
	if task.WorkflowInstance.InstanceID != poisoned.InstanceID {
		t.Fatalf("got task for %q, want %q", task.WorkflowInstance.InstanceID, poisoned.InstanceID)
	}

	for i := 0; i < 3; i++ {
		quarantined, err := b.RecordWorkflowTaskFailure(ctx, task)
		if err != nil {
			t.Fatalf("recording failure: %v", err)
		}
		if i == 2 && !quarantined {
			t.Fatal("expected quarantine at threshold")
		}
	}

	task.Quarantined = true
	terminal := history.NewHistoryEvent(
		task.LastSequenceID+1, time.Now(), history.EventType_WorkflowExecutionFinished,
		&history.ExecutionCompletedAttributes{Error: workflowerrors.FromError(errors.New("boom"))},
	)
	if err := b.CompleteWorkflowTask(ctx, task, core.WorkflowInstanceStateFinished, []*history.Event{terminal}, nil, nil, nil); err != nil {
		t.Fatalf("completing quarantined task: %v", err)
	}

	var (
		state       int
		quarantined bool
		count       int
		hasError    bool
	)
	if err := b.db.QueryRowContext(ctx,
		`SELECT state, quarantined, task_failure_count, (error IS NOT NULL)
		   FROM instances WHERE instance_id = $1 AND execution_id = $2`,
		poisoned.InstanceID, poisoned.ExecutionID,
	).Scan(&state, &quarantined, &count, &hasError); err != nil {
		t.Fatal(err)
	}
	if state != int(core.WorkflowInstanceStateFinished) {
		t.Fatalf("state = %d, want Finished", state)
	}
	if !quarantined {
		t.Fatal("expected quarantined = true")
	}
	if count != 3 {
		t.Fatalf("task_failure_count = %d, want 3 preserved on quarantine", count)
	}
	if !hasError {
		t.Fatal("expected error column to be set")
	}

	// Quarantine is a terminal completion; queued work must be discarded.
	var pending int
	if err := b.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM pending_events WHERE instance_id = $1 AND execution_id = $2",
		poisoned.InstanceID, poisoned.ExecutionID,
	).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending events after quarantine = %d, want 0", pending)
	}

	// --- Reset path: an active completion clears the counter ---
	healthy := create("healthy")
	task = getTask()
	if task.WorkflowInstance.InstanceID != healthy.InstanceID {
		t.Fatalf("got task for %q, want %q", task.WorkflowInstance.InstanceID, healthy.InstanceID)
	}

	if _, err := b.RecordWorkflowTaskFailure(ctx, task); err != nil {
		t.Fatalf("recording failure: %v", err)
	}
	if err := b.CompleteWorkflowTask(ctx, task, core.WorkflowInstanceStateActive, nil, nil, nil, nil); err != nil {
		t.Fatalf("active completion: %v", err)
	}

	if err := b.db.QueryRowContext(ctx,
		"SELECT task_failure_count, quarantined FROM instances WHERE instance_id = $1 AND execution_id = $2",
		healthy.InstanceID, healthy.ExecutionID,
	).Scan(&count, &quarantined); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("task_failure_count = %d, want 0 after active completion", count)
	}
	if quarantined {
		t.Fatal("expected quarantined = false for a healthy instance")
	}
}

// Test_PostgresBackend_RescueQuarantine verifies crash-loop detection: a task whose
// lease keeps expiring without completing is counted (task_rescue_count) and eventually
// handed back already flagged for quarantine.
func Test_PostgresBackend_RescueQuarantine(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 3)
	ctx := context.Background()

	instance := core.NewWorkflowInstance("stuck-"+uuid.New().String(), uuid.New().String())
	if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
		1, time.Now(), history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault},
	)); err != nil {
		t.Fatalf("creating instance: %v", err)
	}

	expire := func() {
		if _, err := b.db.ExecContext(ctx,
			"UPDATE instances SET locked_until = now() - interval '1 second' WHERE instance_id = $1 AND execution_id = $2",
			instance.InstanceID, instance.ExecutionID,
		); err != nil {
			t.Fatal(err)
		}
	}

	// Claim 1 is a fresh task; claims 2..4 each follow an expired lease, so the rescue
	// count reaches the threshold on claim 4.
	for i := 0; i < 4; i++ {
		task, err := b.GetWorkflowTask(ctx, []workflow.Queue{workflow.QueueDefault})
		if err != nil {
			t.Fatalf("claim %d: %v", i+1, err)
		}
		if task == nil {
			t.Fatalf("claim %d: expected a task", i+1)
			return
		}
		if wantQuarantine := i >= 3; task.Quarantined != wantQuarantine {
			t.Fatalf("claim %d: Quarantined=%v, want %v", i+1, task.Quarantined, wantQuarantine)
		}
		expire()
	}

	var rescueCount int
	if err := b.db.QueryRowContext(ctx,
		"SELECT task_rescue_count FROM instances WHERE instance_id = $1 AND execution_id = $2",
		instance.InstanceID, instance.ExecutionID,
	).Scan(&rescueCount); err != nil {
		t.Fatal(err)
	}
	if rescueCount != 3 {
		t.Fatalf("task_rescue_count = %d, want 3", rescueCount)
	}
}
