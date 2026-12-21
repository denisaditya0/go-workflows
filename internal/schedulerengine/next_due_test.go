package schedulerengine

import (
	"context"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/denisaditya0/go-workflows/v2/engine"
	im "github.com/denisaditya0/go-workflows/v2/internal/metrics"
	"github.com/stretchr/testify/require"
)

// dueStore is a schedule store that returns one claimed schedule and a fixed
// next-due hint, recording the starter and advance calls.
type dueStore struct {
	*mockbackend.MockBackend

	claimed []*engine.Schedule
	due     time.Time

	started  []StartRequest
	advanced []string
}

func (s *dueStore) CreateSchedule(context.Context, *engine.Schedule) error { return nil }
func (s *dueStore) UpdateSchedule(context.Context, *engine.Schedule) error { return nil }
func (s *dueStore) DeleteSchedule(context.Context, string) error           { return nil }
func (s *dueStore) GetSchedule(context.Context, string) (*engine.Schedule, error) {
	return nil, engine.ErrScheduleNotFound
}
func (s *dueStore) ListSchedules(context.Context) ([]*engine.Schedule, error) { return nil, nil }
func (s *dueStore) ClaimDueSchedules(context.Context, time.Time, time.Time, int) ([]*engine.Schedule, error) {
	return s.claimed, nil
}
func (s *dueStore) AdvanceSchedule(_ context.Context, id string, _, _, _ time.Time, instanceID, _ string) error {
	s.advanced = append(s.advanced, id+"="+instanceID)
	return nil
}
func (s *dueStore) ReleaseSchedule(context.Context, string) error { return nil }

func (s *dueStore) NextScheduleDue(context.Context, time.Time) (time.Time, error) {
	return s.due, nil
}

func newDueEngine(t *testing.T, store *dueStore) *Engine {
	t.Helper()

	store.MockBackend = &mockbackend.MockBackend{}
	store.On("Options").Return(engine.ApplyOptions())
	store.On("Metrics").Return(im.NewNoopMetricsClient())

	engine, err := New(store, func(_ context.Context, req StartRequest) (string, string, error) {
		store.started = append(store.started, req)
		return req.InstanceID, "exec-1", nil
	}, &Options{PollInterval: time.Millisecond})
	require.NoError(t, err)

	return engine
}

// TestTickReportsNextDue verifies the loop learns when schedules are next due so
// it can sleep until then instead of ticking.
func TestTickReportsNextDue(t *testing.T) {
	due := time.Now().Add(5 * time.Minute).UTC()
	store := &dueStore{due: due}
	engine := newDueEngine(t, store)

	got, err := engine.tick(context.Background())
	require.NoError(t, err)
	require.WithinDuration(t, due, got, time.Second)
}

// TestTickFiresClaimedSchedule verifies a claim runs through the starter with the
// deterministic instance ID and is advanced with the created execution.
func TestTickFiresClaimedSchedule(t *testing.T) {
	fireTime := time.Now().UTC().Truncate(time.Second)
	store := &dueStore{claimed: []*engine.Schedule{{
		ID:           "nightly",
		WorkflowName: "Nightly",
		Enabled:      true,
		Interval:     time.Hour,
		NextRunAt:    fireTime,
	}}}
	engine := newDueEngine(t, store)

	_, err := engine.tick(context.Background())
	require.NoError(t, err)

	require.Len(t, store.started, 1)
	require.Equal(t, scheduledInstanceID("nightly", fireTime), store.started[0].InstanceID)
	require.Equal(t, []string{"nightly=" + store.started[0].InstanceID}, store.advanced)
}
