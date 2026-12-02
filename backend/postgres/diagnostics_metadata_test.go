package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/denisaditya0/go-workflows/backend/history"
	"github.com/denisaditya0/go-workflows/backend/metadata"
	"github.com/denisaditya0/go-workflows/core"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/workflow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Test_PostgresBackend_InstanceFilterMetadata verifies migration 000012's jsonb
// metadata plus the containment filter.
func Test_PostgresBackend_InstanceFilterMetadata(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPoisonBackend(t, 0)
	ctx := context.Background()

	create := func(source, typ string) *core.WorkflowInstance {
		t.Helper()

		instance := core.NewWorkflowInstance("meta-"+uuid.NewString(), uuid.NewString())
		md := metadata.WorkflowMetadata{"source": source}
		if typ != "" {
			md["type"] = typ
		}

		if err := b.CreateWorkflowInstance(ctx, instance, history.NewHistoryEvent(
			1, time.Now(), history.EventType_WorkflowExecutionStarted,
			&history.ExecutionStartedAttributes{Queue: workflow.QueueDefault, Metadata: &md},
		)); err != nil {
			t.Fatalf("creating instance: %v", err)
		}
		return instance
	}

	alpha := create("alpha", "job")
	create("beta", "")

	requireFilter := func(filter map[string]string, wantIDs ...string) {
		t.Helper()

		got, err := b.GetWorkflowInstancesFiltered(ctx, diag.InstanceFilter{Metadata: filter}, "", "", 10)
		require.NoError(t, err)

		gotIDs := make([]string, 0, len(got))
		for _, ref := range got {
			gotIDs = append(gotIDs, ref.Instance.InstanceID)
		}
		require.ElementsMatch(t, wantIDs, gotIDs)
	}

	requireFilter(map[string]string{"source": "alpha"}, alpha.InstanceID)
	requireFilter(map[string]string{"source": "alpha", "type": "job"}, alpha.InstanceID)
	requireFilter(map[string]string{"type": "job"}, alpha.InstanceID)
	requireFilter(map[string]string{"source": "none"})
}
