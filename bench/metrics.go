package main

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
)

type store struct {
	counters *sync.Map

	// mu guards timers and dists (counters use their own sync.Map lock).
	mu     sync.Mutex
	timers map[string][]time.Duration
	dists  map[string][]float64
}

type memMetrics struct {
	tags metrics.Tags
	s    *store
}

func newMemMetrics() *memMetrics {
	return &memMetrics{
		tags: make(metrics.Tags),
		s: &store{
			counters: &sync.Map{},
			timers:   make(map[string][]time.Duration),
			dists:    make(map[string][]float64),
		},
	}
}

func (m *memMetrics) Print() {
	m.s.counters.Range(func(k, v interface{}) bool {
		fmt.Printf("%s: %d\n", k, v)

		return true
	})

	m.s.mu.Lock()
	defer m.s.mu.Unlock()

	// Timing series (e.g. claim-query durations): report count/avg/p50/p95/max
	// so the cost of the claim path is visible in benchmark output.
	timerNames := make([]string, 0, len(m.s.timers))
	for k := range m.s.timers {
		timerNames = append(timerNames, k)
	}
	sort.Strings(timerNames)
	for _, k := range timerNames {
		ds := append([]time.Duration(nil), m.s.timers[k]...)
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		var sum time.Duration
		for _, d := range ds {
			sum += d
		}
		avg := time.Duration(int64(sum) / int64(len(ds)))
		fmt.Printf("%s: count=%d avg=%s p50=%s p95=%s max=%s\n",
			k, len(ds),
			avg.Round(time.Microsecond),
			ds[len(ds)*50/100].Round(time.Microsecond),
			ds[min(len(ds)*95/100, len(ds)-1)].Round(time.Microsecond),
			ds[len(ds)-1].Round(time.Microsecond))
	}

	// Distribution series (e.g. tasks claimed per batch poll).
	distNames := make([]string, 0, len(m.s.dists))
	for k := range m.s.dists {
		distNames = append(distNames, k)
	}
	sort.Strings(distNames)
	for _, k := range distNames {
		vs := append([]float64(nil), m.s.dists[k]...)
		var sum float64
		peak := vs[0]
		for _, v := range vs {
			sum += v
			if v > peak {
				peak = v
			}
		}
		fmt.Printf("%s: count=%d avg=%.1f max=%.0f\n",
			k, len(vs), sum/float64(len(vs)), peak)
	}
}

// Counter implements metrics.Client
func (m *memMetrics) Counter(name string, tags metrics.Tags, value int64) {
	k := key(name, mergeTags(m.tags, tags))

	if v, ok := m.s.counters.Load(k); !ok {
		m.s.counters.Store(k, value)
	} else {
		m.s.counters.Store(k, v.(int64)+value)
	}
}

// Distribution implements metrics.Client
func (m *memMetrics) Distribution(name string, tags metrics.Tags, value float64) {
	k := key(name, mergeTags(m.tags, tags))

	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	m.s.dists[k] = append(m.s.dists[k], value)
}

// Gauge implements metrics.Client
func (m *memMetrics) Gauge(name string, tags metrics.Tags, value int64) {
}

// Timing implements metrics.Client
func (m *memMetrics) Timing(name string, tags metrics.Tags, duration time.Duration) {
	k := key(name, mergeTags(m.tags, tags))

	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	m.s.timers[k] = append(m.s.timers[k], duration)
}

// WithTags implements metrics.Client
func (m *memMetrics) WithTags(tags metrics.Tags) metrics.Client {
	return &memMetrics{
		s:    m.s,
		tags: mergeTags(m.tags, tags),
	}
}

func mergeTags(a, b metrics.Tags) metrics.Tags {
	tags := make(metrics.Tags)
	for k, v := range a {
		tags[k] = v
	}

	for k, v := range b {
		tags[k] = v
	}

	return tags
}

func key(name string, tags metrics.Tags) string {
	t := make([]struct{ Key, Value string }, 0, len(tags))
	for k, v := range tags {
		t = append(t, struct{ Key, Value string }{k, v})
	}

	sort.Slice(t, func(i, j int) bool {
		return t[i].Key < t[j].Key
	})

	var buf bytes.Buffer

	buf.WriteString(name)
	buf.WriteString("[")

	for i, tag := range t {
		if i > 0 {
			buf.WriteString(",")
		}

		buf.WriteString(tag.Key)
		buf.WriteString(":")
		buf.WriteString(tag.Value)
	}

	buf.WriteString("]")

	return buf.String()
}

var _ metrics.Client = (*memMetrics)(nil)
