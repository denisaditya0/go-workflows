package chain

import (
	"fmt"
	"sync"

	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// rule is a registered, immutable chain. Register replaces the whole rule rather
// than mutating it, so match may hand out pointers without copying.
type rule struct {
	id          string
	source      string
	target      string
	queue       core.Queue
	inputs      []payload.Payload
	trigger     Trigger
	enabled     bool
	maxAttempts int
}

// Rules is an in-memory registry of chains. It is safe for concurrent use.
//
// Rules are not persisted. Register them in every process that should apply
// them, before the worker starts handling tasks.
type Rules struct {
	mu        sync.RWMutex
	converter converter.Converter
	byID      map[string]*rule
	bySource  map[string][]*rule
}

// NewRules creates an empty registry. The converter is used to encode target
// inputs when a chain is registered; a nil converter means
// converter.DefaultConverter.
func NewRules(c converter.Converter) *Rules {
	if c == nil {
		c = converter.DefaultConverter
	}
	return &Rules{
		converter: c,
		byID:      map[string]*rule{},
		bySource:  map[string][]*rule{},
	}
}

// Register adds or replaces a chain. Replacing keeps the registry idempotent, so
// it is safe to register the same set of chains on every startup.
func (r *Rules) Register(spec ChainSpec) error {
	if err := validateChainID(spec.ID); err != nil {
		return err
	}

	source, err := workflow.ResolveWorkflowName(spec.Source)
	if err != nil {
		return fmt.Errorf("resolving source workflow: %w", err)
	}
	if err := core.ValidateWorkflowName(source); err != nil {
		return fmt.Errorf("invalid source workflow: %w", err)
	}

	target, err := workflow.ResolveWorkflowName(spec.Target)
	if err != nil {
		return fmt.Errorf("resolving target workflow: %w", err)
	}
	if err := core.ValidateWorkflowName(target); err != nil {
		return fmt.Errorf("invalid target workflow: %w", err)
	}

	if !spec.Trigger.valid() {
		return fmt.Errorf("invalid chain trigger %d", int(spec.Trigger))
	}

	queue := spec.Queue
	if queue == "" {
		queue = workflow.QueueDefault
	}
	if err := core.ValidQueue(queue); err != nil {
		return fmt.Errorf("invalid queue %q: %w", queue, err)
	}

	inputs, err := workflow.EncodeInputs(r.converter, "chain", spec.Args...)
	if err != nil {
		return err
	}

	enabled := true
	if spec.Enabled != nil {
		enabled = *spec.Enabled
	}

	maxAttempts := spec.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}

	rl := &rule{
		id:          spec.ID,
		source:      source,
		target:      target,
		queue:       queue,
		inputs:      inputs,
		trigger:     spec.Trigger,
		enabled:     enabled,
		maxAttempts: maxAttempts,
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if old, ok := r.byID[rl.id]; ok && old.source != rl.source {
		r.bySource[old.source] = removeRule(r.bySource[old.source], rl.id)
	}

	r.byID[rl.id] = rl
	r.bySource[rl.source] = append(removeRule(r.bySource[rl.source], rl.id), rl)

	return nil
}

// Unregister removes a chain by ID. It reports whether a chain was removed.
func (r *Rules) Unregister(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	old, ok := r.byID[id]
	if !ok {
		return false
	}

	delete(r.byID, id)
	r.bySource[old.source] = removeRule(r.bySource[old.source], id)
	return true
}

// match returns the enabled rules for source that fire on trigger.
func (r *Rules) match(source string, trigger Trigger) []*rule {
	r.mu.RLock()
	defer r.mu.RUnlock()

	candidates := r.bySource[source]
	if len(candidates) == 0 {
		return nil
	}

	var matched []*rule
	for _, rl := range candidates {
		if rl.enabled && rl.trigger == trigger {
			matched = append(matched, rl)
		}
	}
	return matched
}

func removeRule(rules []*rule, id string) []*rule {
	out := rules[:0]
	for _, rl := range rules {
		if rl.id != id {
			out = append(out, rl)
		}
	}
	return out
}
