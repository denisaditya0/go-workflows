package engine

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/engine/history"
)

// WorkflowSignalWithStarter is implemented by backends that can start a workflow
// and deliver a signal in one transaction.
//
// Implementations must:
//   - create a new execution from startEvent when the instance has no active
//     execution, then append signalEvent to that execution; or
//   - append signalEvent to the existing active execution, without creating a
//     new one.
//
// The returned instance is the execution that received the signal: the newly
// created one when created is true, otherwise the active one. The call is
// atomic: either both the execution and the signal are visible, or neither is.
//
// A backend that does not implement this interface is still a valid Backend;
// client.SignalWithStart then returns client.ErrSignalWithStartNotSupported.
type WorkflowSignalWithStarter interface {
	SignalWithStart(ctx context.Context, instance *WorkflowInstance, startEvent, signalEvent *history.Event) (target *WorkflowInstance, created bool, err error)
}
