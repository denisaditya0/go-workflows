package worker

import "testing"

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
