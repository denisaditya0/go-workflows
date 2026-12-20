package keys

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogIsWellFormed(t *testing.T) {
	seen := make(map[string]struct{}, len(Catalog))
	validKinds := map[MetricKind]struct{}{
		KindCounter:      {},
		KindGauge:        {},
		KindTiming:       {},
		KindDistribution: {},
	}

	for _, spec := range Catalog {
		require.NotEmpty(t, spec.Name)
		require.True(t, strings.HasPrefix(spec.Name, Prefix), "%s must use the workflows. prefix", spec.Name)

		_, duplicate := seen[spec.Name]
		require.False(t, duplicate, "duplicate metric key %s", spec.Name)
		seen[spec.Name] = struct{}{}

		_, valid := validKinds[spec.Kind]
		require.True(t, valid, "%s has kind %q", spec.Name, spec.Kind)
		require.NotEmpty(t, spec.Unit, "%s must declare a unit", spec.Name)
		require.NotEmpty(t, spec.Description, "%s must describe what it means", spec.Name)

		for _, tag := range spec.Tags {
			require.NotEmpty(t, tag, "%s has an empty tag name", spec.Name)
		}
	}
}

// TestEmittedKeysAreCatalogued lists the keys the engines emit. Adding an
// emission requires adding it to Catalog (and docs/metrics.md).
func TestEmittedKeysAreCatalogued(t *testing.T) {
	catalogued := make(map[string]struct{}, len(Catalog))
	for _, spec := range Catalog {
		catalogued[spec.Name] = struct{}{}
	}

	emitted := []string{
		WorkflowInstanceCreated, WorkflowInstanceFinished,
		WorkflowTaskProcessed, WorkflowTaskDelay, WorkflowTaskFailed, TaskPanic,
		TaskPollError, TaskLeaseLost, TaskStuck,
		WorkflowInstanceCacheSize, WorkflowInstanceCacheEviction,
		ActivityTaskScheduled, ActivityTaskProcessed, ActivityTaskDelay, ActivityTaskFailed, ActivityTaskAbandoned,
		NotifyListenerConnected, NotifyListenerReconnects,
		WorkflowTaskBatchSize, ActivityTaskBatchSize,
		WorkflowTaskClaimDuration, ActivityTaskClaimDuration,
		SchedulerTickClaimed, SchedulerClaimDuration, SchedulerFired, SchedulerSkipped, SchedulerErrors,
	}

	for _, name := range emitted {
		_, ok := catalogued[name]
		require.True(t, ok, "metric %s is emitted but missing from Catalog", name)
	}
}
