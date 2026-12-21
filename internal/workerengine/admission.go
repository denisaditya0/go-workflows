package workerengine

import (
	"sync"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

// QueueGate tracks queues paused at runtime. A single gate is shared by the
// workflow and activity engine workers so pausing a queue stops both from
// claiming new tasks for it. In-flight tasks are unaffected and finish normally.
type QueueGate struct {
	mu     sync.RWMutex
	paused map[core.Queue]struct{}
}

// NewQueueGate creates an empty gate with no queues paused.
func NewQueueGate() *QueueGate {
	return &QueueGate{paused: make(map[core.Queue]struct{})}
}

// Pause stops polling for the given queue. Pausing an already-paused queue is a
// no-op.
func (g *QueueGate) Pause(q core.Queue) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.paused == nil {
		g.paused = make(map[core.Queue]struct{})
	}
	g.paused[q] = struct{}{}
}

// Resume allows polling for the given queue again. Resuming a queue that is not
// paused is a no-op.
func (g *QueueGate) Resume(q core.Queue) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.paused, q)
}

// IsPaused reports whether the given queue is currently paused.
func (g *QueueGate) IsPaused(q core.Queue) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()

	_, ok := g.paused[q]
	return ok
}

// filter returns the queues that are not paused. When nothing is paused it
// returns the input slice unchanged to keep the common path allocation-free.
func (g *QueueGate) filter(queues []core.Queue) []core.Queue {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if len(g.paused) == 0 {
		return queues
	}

	out := make([]core.Queue, 0, len(queues))
	for _, q := range queues {
		if _, paused := g.paused[q]; !paused {
			out = append(out, q)
		}
	}

	return out
}
