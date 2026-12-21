package metrics

import (
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend/metrics"
)

// Timer measures one span and records it as a Timing metric (a duration, in
// whatever unit the client chooses; the engine treats Timing as a duration).
// Stop is idempotent: the first call records, later calls are no-ops.
type Timer struct {
	client metrics.Client
	start  time.Time
	name   string
	tags   metrics.Tags

	once sync.Once
}

func NewTimer(client metrics.Client, name string, tags metrics.Tags) *Timer {
	return &Timer{
		client: client,
		start:  time.Now(),
		name:   name,
		tags:   tags,
	}
}

// Stop records the elapsed time once.
func (t *Timer) Stop() {
	t.once.Do(func() {
		t.client.Timing(t.name, t.tags, time.Since(t.start))
	})
}
