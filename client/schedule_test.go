package client

import (
	"context"
	"log/slog"
	"sort"
	"testing"
	"time"

	mockbackend "github.com/denisaditya0/go-workflows/v2/engine/mock"

	"github.com/benbjohnson/clock"
	"github.com/denisaditya0/go-workflows/v2/engine"
	sched "github.com/denisaditya0/go-workflows/v2/internal/schedule"
	"github.com/stretchr/testify/require"
)

type fakeScheduleStore struct {
	schedules map[string]*engine.Schedule
	updated   *engine.Schedule
}

func (f *fakeScheduleStore) CreateSchedule(_ context.Context, s *engine.Schedule) error {
	f.schedules[s.ID] = s
	return nil
}

func (f *fakeScheduleStore) UpdateSchedule(_ context.Context, s *engine.Schedule) error {
	f.updated = s
	f.schedules[s.ID] = s
	return nil
}

func (f *fakeScheduleStore) DeleteSchedule(_ context.Context, id string) error {
	delete(f.schedules, id)
	return nil
}

func (f *fakeScheduleStore) GetSchedule(_ context.Context, id string) (*engine.Schedule, error) {
	s, ok := f.schedules[id]
	if !ok {
		return nil, engine.ErrScheduleNotFound
	}
	return s, nil
}

func (f *fakeScheduleStore) ListSchedules(context.Context) ([]*engine.Schedule, error) {
	out := make([]*engine.Schedule, 0, len(f.schedules))
	for _, s := range f.schedules {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeScheduleStore) ListSchedulesPage(_ context.Context, limit int, afterID string) ([]*engine.Schedule, error) {
	all := make([]*engine.Schedule, 0, len(f.schedules))
	for _, s := range f.schedules {
		all = append(all, s)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })

	out := make([]*engine.Schedule, 0, len(all))
	for _, s := range all {
		if afterID != "" && s.ID <= afterID {
			continue
		}
		out = append(out, s)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakeScheduleStore) ClaimDueSchedules(context.Context, time.Time, time.Time, int) ([]*engine.Schedule, error) {
	return nil, nil
}

func (f *fakeScheduleStore) AdvanceSchedule(context.Context, string, time.Time, time.Time, time.Time, string, string) error {
	return nil
}

func (f *fakeScheduleStore) ReleaseSchedule(context.Context, string) error {
	return nil
}

func newTestScheduleClient(store *fakeScheduleStore) *ScheduleClient {
	b := &mockbackend.MockBackend{}
	b.On("Options").Return(engine.ApplyOptions())

	return &ScheduleClient{
		backend:  b,
		store:    store,
		clock:    clock.New(),
		logger:   slog.Default(),
		resolver: sched.NewResolver(),
	}
}

func TestScheduleClientUpdatePreservesState(t *testing.T) {
	next := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	created := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	existing := &engine.Schedule{
		ID:              "s1",
		WorkflowName:    "WF",
		Cron:            "0 0 * * *",
		TimeZone:        "UTC",
		Enabled:         true,
		NextRunAt:       next,
		LastInstanceID:  "inst",
		LastExecutionID: "exec",
		NumFired:        4,
		CreatedAt:       created,
	}
	store := &fakeScheduleStore{schedules: map[string]*engine.Schedule{"s1": existing}}
	s := newTestScheduleClient(store)

	updated, err := s.Update(context.Background(), ScheduleSpec{
		ID:       "s1",
		Workflow: "WF2",
		Cron:     "0 0 * * *",
		TimeZone: "UTC",
	})
	require.NoError(t, err)

	require.Equal(t, "WF2", updated.WorkflowName)
	require.True(t, updated.NextRunAt.Equal(next), "unchanged trigger must preserve next run")
	require.True(t, updated.Enabled, "nil Enabled must preserve the existing state")
	require.Equal(t, "inst", updated.LastInstanceID)
	require.Equal(t, "exec", updated.LastExecutionID)
	require.Equal(t, int64(4), updated.NumFired)
	require.True(t, updated.CreatedAt.Equal(created))
}

func TestScheduleClientCreateRejectsSubMillisecondInterval(t *testing.T) {
	s := newTestScheduleClient(&fakeScheduleStore{schedules: map[string]*engine.Schedule{}})
	ctx := context.Background()

	_, err := s.Create(ctx, ScheduleSpec{
		ID:       "too-fast",
		Workflow: "WF",
		Interval: time.Nanosecond,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "below the minimum")

	created, err := s.Create(ctx, ScheduleSpec{
		ID:       "at-floor",
		Workflow: "WF",
		Interval: MinScheduleInterval,
	})
	require.NoError(t, err)
	require.Equal(t, MinScheduleInterval, created.Interval)
}

func TestScheduleClientUpdateRecomputesChangedTrigger(t *testing.T) {
	existing := &engine.Schedule{
		ID:           "s1",
		WorkflowName: "WF",
		Cron:         "0 0 * * *",
		TimeZone:     "UTC",
		Enabled:      true,
		NextRunAt:    time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	store := &fakeScheduleStore{schedules: map[string]*engine.Schedule{"s1": existing}}
	s := newTestScheduleClient(store)

	updated, err := s.Update(context.Background(), ScheduleSpec{
		ID:       "s1",
		Workflow: "WF",
		Cron:     "0 12 * * *",
		TimeZone: "UTC",
	})
	require.NoError(t, err)
	require.False(t, updated.NextRunAt.Equal(existing.NextRunAt), "changed trigger should recompute next run")
	require.Equal(t, "0 12 * * *", updated.Cron)
}

func TestScheduleClientUpdateEnablesDisabled(t *testing.T) {
	existing := &engine.Schedule{
		ID:        "s1",
		Cron:      "0 0 * * *",
		TimeZone:  "UTC",
		Enabled:   false,
		NextRunAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	store := &fakeScheduleStore{schedules: map[string]*engine.Schedule{"s1": existing}}
	s := newTestScheduleClient(store)

	enabled := true
	updated, err := s.Update(context.Background(), ScheduleSpec{
		ID:       "s1",
		Workflow: "WF",
		Cron:     "0 0 * * *",
		TimeZone: "UTC",
		Enabled:  &enabled,
	})
	require.NoError(t, err)
	require.True(t, updated.Enabled)
	require.False(t, updated.NextRunAt.Equal(existing.NextRunAt), "re-enabling should recompute the next run")
}

func TestScheduleClientUpdateNotFound(t *testing.T) {
	store := &fakeScheduleStore{schedules: map[string]*engine.Schedule{}}
	s := newTestScheduleClient(store)

	_, err := s.Update(context.Background(), ScheduleSpec{ID: "missing", Workflow: "WF", Cron: "* * * * *"})
	require.ErrorIs(t, err, engine.ErrScheduleNotFound)
}

func TestScheduleClientSync(t *testing.T) {
	store := &fakeScheduleStore{schedules: map[string]*engine.Schedule{}}
	s := newTestScheduleClient(store)
	ctx := context.Background()

	specs := []ScheduleSpec{
		{ID: "app-a", Workflow: "A", Cron: "0 0 * * *", TimeZone: "UTC"},
		{ID: "app-b", Workflow: "B", Interval: time.Minute},
	}

	result, err := s.Sync(ctx, specs, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"app-a", "app-b"}, result.Created)
	require.Empty(t, result.Updated)
	require.Empty(t, result.Unchanged)
	require.Len(t, store.schedules, 2)

	result, err = s.Sync(ctx, specs, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"app-a", "app-b"}, result.Unchanged)
	require.Empty(t, result.Created)
	require.Empty(t, result.Updated)

	specs[1].Interval = 2 * time.Minute
	result, err = s.Sync(ctx, specs, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"app-b"}, result.Updated)

	// Prefixed schedules not declared are removed; others are preserved.
	store.schedules["app-stray"] = &engine.Schedule{ID: "app-stray", WorkflowName: "X", Cron: "* * * * *", TimeZone: "UTC"}
	store.schedules["manual"] = &engine.Schedule{ID: "manual", WorkflowName: "Y", Cron: "* * * * *", TimeZone: "UTC"}

	result, err = s.Sync(ctx, specs, &SyncOptions{DeleteMissing: true, Prefix: "app-"})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"app-stray"}, result.Deleted)
	require.NotContains(t, store.schedules, "app-stray")
	require.Contains(t, store.schedules, "manual")
}
