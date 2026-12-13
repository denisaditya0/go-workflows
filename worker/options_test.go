package worker

import (
	"testing"
	"time"
)

// TestResolveMaxParallel documents the public→engine mapping: the public API
// treats 0 as "apply the default cap" and negative as "no limit", while the
// engine treats 0 as unlimited and positive as a cap.
func TestResolveMaxParallel(t *testing.T) {
	cases := []struct {
		name string
		in   int
		want int
	}{
		{"zero applies the default cap", 0, DefaultMaxParallelTasks},
		{"positive passes through", 42, 42},
		{"negative means unlimited (engine 0)", -1, 0},
		{"large negative also unlimited", -100, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveMaxParallel(tc.in); got != tc.want {
				t.Errorf("resolveMaxParallel(%d) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

// TestDefaultOptionsBounded guards the safe default: a default-configured
// worker must cap concurrency rather than run unbounded.
func TestDefaultOptionsBounded(t *testing.T) {
	if DefaultOptions.MaxParallelWorkflowTasks != 0 {
		t.Errorf("DefaultOptions.MaxParallelWorkflowTasks = %d, want 0 (resolved to DefaultMaxParallelTasks)",
			DefaultOptions.MaxParallelWorkflowTasks)
	}
	if DefaultOptions.MaxParallelActivityTasks != 0 {
		t.Errorf("DefaultOptions.MaxParallelActivityTasks = %d, want 0 (resolved to DefaultMaxParallelTasks)",
			DefaultOptions.MaxParallelActivityTasks)
	}
	if DefaultMaxParallelTasks <= 0 {
		t.Fatalf("DefaultMaxParallelTasks = %d, want a positive cap", DefaultMaxParallelTasks)
	}
	if resolveMaxParallel(DefaultOptions.MaxParallelWorkflowTasks) != DefaultMaxParallelTasks {
		t.Error("default workflow options must resolve to the default cap")
	}
	if resolveMaxParallel(DefaultOptions.MaxParallelActivityTasks) != DefaultMaxParallelTasks {
		t.Error("default activity options must resolve to the default cap")
	}
}

// TestResolvePollingInterval documents the polling-backoff mapping: the
// default (0) enables backoff — bounded by DefaultMaxPollingInterval when the
// backend cannot notify (otherwise the engine's 30s default applies), while an
// explicit cap or a negative opt-out passes through unchanged.
func TestResolvePollingInterval(t *testing.T) {
	var noNotify <-chan struct{}         // nil: polling is the only discovery path
	withNotify := make(chan struct{}, 1) // LISTEN/NOTIFY enabled

	cases := []struct {
		name  string
		in    time.Duration
		ready <-chan struct{}
		want  time.Duration
	}{
		{"default without notifications gets the bounded default", 0, noNotify, DefaultMaxPollingInterval},
		{"default with notifications defers to the engine (30s)", 0, withNotify, 0},
		{"explicit cap passes through", 5 * time.Second, noNotify, 5 * time.Second},
		{"explicit cap passes through with notifications", 5 * time.Second, withNotify, 5 * time.Second},
		{"negative opt-out passes through (no backoff)", -1, noNotify, -1},
		{"negative opt-out passes through with notifications", -1, withNotify, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveMaxPollingInterval(tc.in, tc.ready); got != tc.want {
				t.Errorf("resolveMaxPollingInterval(%v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}
