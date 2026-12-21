package postgres

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/stretchr/testify/require"
)

// Test_PostgresBackend_SignalWithStart_Concurrent pins the atomicity: concurrent
// callers on a fresh instance create exactly one execution, and every signal is
// delivered to it.
func Test_PostgresBackend_SignalWithStart_Concurrent(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	b := newPendingSignalsBackend(t,
		engine.WithMaxPendingSignalsPerInstance(0),
		// The full suite runs packages in parallel under -race; lock waits must not
		// trip the default 30s statement timeout.
		engine.WithQueryTimeout(2*time.Minute),
	)
	ctx := context.Background()

	instanceID := "sws-concurrent-" + uuid.New().String()
	const callers = 8

	// Build the events in the test goroutine: newTest* helpers assert with require.
	starts := make([]*history.Event, callers)
	signalEvents := make([]*history.Event, callers)
	for i := range starts {
		starts[i] = newTestStartEvent(t, "SignalWithStartWorkflow")
		signalEvents[i] = newTestSignalEvent(t, "go", i)
	}

	var (
		wg      sync.WaitGroup
		created atomic.Int32
		errs    = make(chan error, callers)
	)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			instance := core.NewWorkflowInstance(instanceID, uuid.New().String())
			_, wasCreated, err := b.SignalWithStart(ctx, instance, starts[i], signalEvents[i])
			if err != nil {
				errs <- err
				return
			}
			if wasCreated {
				created.Add(1)
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, int32(1), created.Load(), "exactly one caller may create the execution")

	var signals int
	require.NoError(t, b.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pending_events WHERE instance_id = $1 AND event_type = $2`,
		instanceID, history.EventType_SignalReceived).Scan(&signals))
	require.Equal(t, callers, signals, "every signal must be delivered")
}
