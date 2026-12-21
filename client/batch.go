package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

// DefaultBatchConcurrency is the maximum number of in-flight control-plane
// operations for one batch call when WithBatchConcurrency is not given.
const DefaultBatchConcurrency = 8

// BatchOptions configures a batch control-plane call.
type BatchOptions struct {
	// Concurrency is the maximum number of operations in flight at once.
	// Values <= 0 select DefaultBatchConcurrency.
	Concurrency int
}

// BatchOption configures a batch control-plane call.
type BatchOption func(*BatchOptions)

// WithBatchConcurrency sets the maximum number of operations in flight at once.
// Values <= 0 select DefaultBatchConcurrency.
func WithBatchConcurrency(concurrency int) BatchOption {
	return func(o *BatchOptions) {
		o.Concurrency = concurrency
	}
}

// BatchResult is the outcome of one item in a batch call. The result slice
// returned by a batch call has one entry per input, in the same order as the
// input slice.
type BatchResult struct {
	// InstanceID identifies the target instance.
	InstanceID string

	// ExecutionID identifies the target execution when the operation targets a
	// specific one (cancel, terminate, remove). It is empty for batch signal,
	// which targets the instance's active execution.
	ExecutionID string

	// Err is the item's error, or nil when the operation succeeded.
	Err error
}

// BatchError is returned by a batch call when at least one item failed. The
// individual results are still returned, so callers can inspect every outcome;
// BatchError.Unwrap exposes each failed item's error for errors.Is and errors.As.
type BatchError struct {
	// Total is the number of items in the batch.
	Total int

	// Failures holds one wrapped error per failed item, including the item index
	// and instance ID.
	Failures []error
}

// Error implements error.
func (e *BatchError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "batch failed"
	}
	if len(e.Failures) == 1 {
		return e.Failures[0].Error()
	}
	return fmt.Sprintf("%d of %d batch operations failed: %v (and %d more)",
		len(e.Failures), e.Total, e.Failures[0], len(e.Failures)-1)
}

// Unwrap exposes every failed item's error.
func (e *BatchError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return e.Failures
}

var errNilWorkflowInstance = errors.New("workflow instance is nil")

// batchKey identifies one target in a batch.
type batchKey struct {
	instanceID  string
	executionID string
}

// BatchSignalWorkflow signals many workflow instances with the same signal name
// and argument. Each item is an independent SignalWorkflow call, so existing
// client middleware wraps every item, and the batch is not transactional: some
// items may succeed while others fail.
//
// The returned results are aligned with instanceIDs and always have the same
// length. If any item fails, the returned error is a *BatchError summarising the
// failures while all results are still returned. The signal name and argument are
// validated and converted once before any item runs, so a validation or
// conversion error fails the call with no results.
//
// Concurrency is bounded by DefaultBatchConcurrency or WithBatchConcurrency.
// Items not yet started when ctx is canceled fail with ctx.Err().
func (c *Client) BatchSignalWorkflow(
	ctx context.Context,
	instanceIDs []string,
	name string,
	arg any,
	opts ...BatchOption,
) ([]BatchResult, error) {
	if err := core.ValidateSignalName(name); err != nil {
		return nil, err
	}

	input, err := c.backend.Options().Converter.To(arg)
	if err != nil {
		return nil, fmt.Errorf("converting arguments: %w", err)
	}

	keys := make([]batchKey, len(instanceIDs))
	for i, instanceID := range instanceIDs {
		keys[i] = batchKey{instanceID: instanceID}
	}

	return runBatch(ctx, keys, opts, func(ctx context.Context, i int) error {
		return c.signalWorkflowWithPayload(ctx, instanceIDs[i], name, input)
	})
}

// BatchCancelWorkflowInstances requests cancellation of many workflow instances.
// Each item is an independent CancelWorkflowInstance call, so existing client
// middleware wraps every item, and the batch is not transactional: some items may
// succeed while others fail.
//
// The returned results are aligned with instances and always have the same
// length. If any item fails, the returned error is a *BatchError summarising the
// failures while all results are still returned. A nil instance is reported as an
// item error instead of panicking.
//
// Concurrency is bounded by DefaultBatchConcurrency or WithBatchConcurrency.
// Items not yet started when ctx is canceled fail with ctx.Err().
func (c *Client) BatchCancelWorkflowInstances(
	ctx context.Context,
	instances []*core.WorkflowInstance,
	opts ...BatchOption,
) ([]BatchResult, error) {
	keys := batchKeysForInstances(instances)

	return runBatch(ctx, keys, opts, func(ctx context.Context, i int) error {
		if instances[i] == nil {
			return errNilWorkflowInstance
		}
		return c.CancelWorkflowInstance(ctx, instances[i])
	})
}

// BatchTerminateWorkflowInstances force-stops many workflow instances with the
// same reason. Each item is an independent TerminateWorkflowInstance call, so
// existing client middleware wraps every item, and the batch is not
// transactional: some items may succeed while others fail. Backends that do not
// implement engine.WorkflowTerminator report engine.ErrNotSupported on each item.
//
// The returned results are aligned with instances and always have the same
// length. If any item fails, the returned error is a *BatchError summarising the
// failures while all results are still returned. A nil instance is reported as an
// item error instead of panicking.
//
// Concurrency is bounded by DefaultBatchConcurrency or WithBatchConcurrency.
// Items not yet started when ctx is canceled fail with ctx.Err().
func (c *Client) BatchTerminateWorkflowInstances(
	ctx context.Context,
	instances []*core.WorkflowInstance,
	reason string,
	opts ...BatchOption,
) ([]BatchResult, error) {
	keys := batchKeysForInstances(instances)

	return runBatch(ctx, keys, opts, func(ctx context.Context, i int) error {
		if instances[i] == nil {
			return errNilWorkflowInstance
		}
		return c.TerminateWorkflowInstance(ctx, instances[i], reason)
	})
}

// BatchRemoveWorkflowInstances removes many finished workflow instances. Each
// item is an independent RemoveWorkflowInstance call, so existing client
// middleware wraps every item, and the batch is not transactional: some items may
// succeed while others fail. Use RemoveWorkflowInstances for a time-based
// retention sweep.
//
// The returned results are aligned with instances and always have the same
// length. If any item fails, the returned error is a *BatchError summarising the
// failures while all results are still returned. A nil instance is reported as an
// item error instead of panicking.
//
// Concurrency is bounded by DefaultBatchConcurrency or WithBatchConcurrency.
// Items not yet started when ctx is canceled fail with ctx.Err().
func (c *Client) BatchRemoveWorkflowInstances(
	ctx context.Context,
	instances []*core.WorkflowInstance,
	opts ...BatchOption,
) ([]BatchResult, error) {
	keys := batchKeysForInstances(instances)

	return runBatch(ctx, keys, opts, func(ctx context.Context, i int) error {
		if instances[i] == nil {
			return errNilWorkflowInstance
		}
		return c.RemoveWorkflowInstance(ctx, instances[i])
	})
}

func batchKeysForInstances(instances []*core.WorkflowInstance) []batchKey {
	keys := make([]batchKey, len(instances))
	for i, instance := range instances {
		if instance != nil {
			keys[i] = batchKey{
				instanceID:  instance.InstanceID,
				executionID: instance.ExecutionID,
			}
		}
	}
	return keys
}

// runBatch fans op out over keys with bounded concurrency, preserving input
// order in the results. It always attempts every item unless ctx is already
// canceled.
func runBatch(
	ctx context.Context,
	keys []batchKey,
	opts []BatchOption,
	op func(ctx context.Context, i int) error,
) ([]BatchResult, error) {
	results := make([]BatchResult, len(keys))
	for i, key := range keys {
		results[i] = BatchResult{
			InstanceID:  key.instanceID,
			ExecutionID: key.executionID,
		}
	}
	if len(keys) == 0 {
		return results, nil
	}

	var bo BatchOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&bo)
		}
	}
	concurrency := bo.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultBatchConcurrency
	}
	if concurrency > len(keys) {
		concurrency = len(keys)
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(keys) {
					return
				}
				if err := ctx.Err(); err != nil {
					results[i].Err = err
					continue
				}
				results[i].Err = op(ctx, i)
			}
		}()
	}
	wg.Wait()

	failures := make([]error, 0, len(results))
	for i, result := range results {
		if result.Err == nil {
			continue
		}
		failures = append(failures, fmt.Errorf(
			"batch item %d (instance %q): %w", i, result.InstanceID, result.Err))
	}
	if len(failures) > 0 {
		return results, &BatchError{Total: len(results), Failures: failures}
	}

	return results, nil
}
