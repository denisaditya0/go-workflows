// Package metricstest records metrics.Client calls for assertions.
package metricstest

import (
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
	"github.com/denisaditya0/go-workflows/v2/backend/metrics/keys"
)

// Event is one recorded metric call.
type Event struct {
	Name     string
	Kind     keys.MetricKind
	Tags     map[string]string
	Value    float64
	Duration time.Duration
}

type store struct {
	mu     sync.Mutex
	events []Event
}

// Recorder is a metrics.Client that keeps every call. WithTags returns a recorder
// sharing the same event log with the extra labels applied.
type Recorder struct {
	root *store
	tags metrics.Tags
}

func New() *Recorder {
	return &Recorder{root: &store{}}
}

func (r *Recorder) Counter(name string, tags metrics.Tags, value int64) {
	r.record(keys.KindCounter, name, tags, float64(value), 0)
}

func (r *Recorder) Distribution(name string, tags metrics.Tags, value float64) {
	r.record(keys.KindDistribution, name, tags, value, 0)
}

func (r *Recorder) Gauge(name string, tags metrics.Tags, value int64) {
	r.record(keys.KindGauge, name, tags, float64(value), 0)
}

func (r *Recorder) Timing(name string, tags metrics.Tags, duration time.Duration) {
	r.record(keys.KindTiming, name, tags, 0, duration)
}

// WithTags returns a recorder that adds tags to every event. Neither the receiver
// nor the caller's tags map is mutated.
func (r *Recorder) WithTags(tags metrics.Tags) metrics.Client {
	merged := make(metrics.Tags, len(r.tags)+len(tags))
	for k, v := range r.tags {
		merged[k] = v
	}
	for k, v := range tags {
		merged[k] = v
	}

	return &Recorder{root: r.root, tags: merged}
}

// Events returns a copy of everything recorded so far.
func (r *Recorder) Events() []Event {
	r.root.mu.Lock()
	defer r.root.mu.Unlock()

	out := make([]Event, len(r.root.events))
	for i, e := range r.root.events {
		tags := make(map[string]string, len(e.Tags))
		for k, v := range e.Tags {
			tags[k] = v
		}
		e.Tags = tags
		out[i] = e
	}

	return out
}

// Count reports how many events with the given kind and name were recorded.
func (r *Recorder) Count(kind keys.MetricKind, name string) int {
	n := 0
	for _, e := range r.Events() {
		if e.Kind == kind && e.Name == name {
			n++
		}
	}

	return n
}

func (r *Recorder) record(kind keys.MetricKind, name string, tags metrics.Tags, value float64, dur time.Duration) {
	merged := make(map[string]string, len(r.tags)+len(tags))
	for k, v := range r.tags {
		merged[k] = v
	}
	for k, v := range tags {
		merged[k] = v
	}

	r.root.mu.Lock()
	defer r.root.mu.Unlock()
	r.root.events = append(r.root.events, Event{
		Name:     name,
		Kind:     kind,
		Tags:     merged,
		Value:    value,
		Duration: dur,
	})
}
