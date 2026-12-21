// Package chain adds completion-driven workflow chaining to the engine: when an
// instance of a source workflow ends, the hook starts a target workflow instance.
// The source workflow does not need to know about its successor, so "A then B"
// can be expressed without editing A.
//
// Chaining is implemented as a middleware.Hook. The worker invokes it after a
// workflow task is committed and never during replay, so chaining cannot affect
// workflow determinism. Because the hook runs in the worker that commits the
// source's terminal event, chaining is in-process and best-effort: a hand-off can
// be lost if the process exits after the source commits but before the target is
// created. That window is small, but it is real.
//
// Use a subworkflow when the successor must be owned by its predecessor or must
// not be lost. See the package documentation in docs/chains.md.
package chain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// MaxChainIDLength is the maximum length of a chain ID. Target instance IDs are
// derived from it and must stay within core.MaxInstanceIDLength.
const MaxChainIDLength = core.MaxScheduleIDLength

// DefaultMaxAttempts is used when a chain does not specify MaxAttempts.
const DefaultMaxAttempts = 5

// Trigger selects which outcome of the source workflow fires the chain.
//
// The zero value is TriggerCompleted so existing ChainSpec values keep their
// meaning.
type Trigger int

const (
	// TriggerCompleted fires when the source finishes without an error.
	TriggerCompleted Trigger = iota

	// TriggerFailed fires when the source finishes with an error.
	TriggerFailed

	// TriggerCanceled fires when the source is canceled.
	TriggerCanceled
)

// String returns a human-readable name for the trigger.
func (t Trigger) String() string {
	switch t {
	case TriggerCompleted:
		return "completed"
	case TriggerFailed:
		return "failed"
	case TriggerCanceled:
		return "canceled"
	default:
		return fmt.Sprintf("Trigger(%d)", int(t))
	}
}

func (t Trigger) valid() bool {
	return t == TriggerCompleted || t == TriggerFailed || t == TriggerCanceled
}

// ChainSpec is a user-facing description of a chain. Args are converted with the
// converter supplied to NewRules, like client.CreateWorkflowInstance.
type ChainSpec struct {
	// ID is the stable identifier of the chain. Required, max 200 chars. It is
	// also part of the deterministic target instance ID, so changing it maps a
	// given source to a different target instance.
	ID string

	// Source is the workflow whose termination is observed. Either a workflow
	// function or its registered name.
	Source workflow.Workflow

	// Target is the workflow to start. Either a workflow function or its
	// registered name.
	Target workflow.Workflow

	// Queue is the queue to start the target on. Defaults to the default queue.
	Queue workflow.Queue

	// Args are the target workflow arguments.
	Args []any

	// Trigger selects completed (default), failed, or canceled sources.
	Trigger Trigger

	// Enabled defaults to true when nil.
	Enabled *bool

	// MaxAttempts is the maximum number of times the hook tries to start the
	// target before giving up. Zero means the default (5).
	MaxAttempts int
}

// InstanceID returns the deterministic instance ID for the target of a chain.
//
// The ID is derived from the chain ID and the source instance ID, so the same
// source always maps to the same target instance. Retries therefore collide with
// an already-created target (engine.ErrInstanceAlreadyExists), which the hook
// treats as success. Creating the target yourself with this ID is also safe.
func InstanceID(chainID, sourceInstanceID string) string {
	h := sha256.New()
	h.Write([]byte(chainID))
	h.Write([]byte{0})
	h.Write([]byte(sourceInstanceID))
	return chainID + "-" + hex.EncodeToString(h.Sum(nil)[:8])
}

func validateChainID(id string) error {
	if id == "" {
		return fmt.Errorf("chain ID must not be empty")
	}
	if len(id) > MaxChainIDLength {
		return fmt.Errorf("chain ID too long: %d > %d", len(id), MaxChainIDLength)
	}
	return nil
}
