// Package client is the control plane and external entry point: create, signal,
// cancel, and query workflow instances, and wait for results. It records intent
// by calling the backend; it does not execute workflow or activity code and does
// not call the worker. See docs/architecture.md (Flow A).
package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"uuid"

	"github.com/benbjohnson/clock"
	"github.com/cenkalti/backoff/v4"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/converter"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	a "github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
	"github.com/denisaditya0/go-workflows/v2/internal/common/log"
	"github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// ErrWorkflowCanceled is returned when a workflow was already canceled.
var ErrWorkflowCanceled = errors.New("workflow canceled")

// ErrWorkflowTerminated is returned when a workflow was already terminated.
var ErrWorkflowTerminated = errors.New("workflow terminated")

type WorkflowInstanceOptions struct {
	// Queue is the queue the workflow instance will be created in. Must be a valid queue
	// for the given backend. If not set, will default to the default queue
	Queue workflow.Queue

	InstanceID string
}

type Client struct {
	backend engine.Backend
	clock   clock.Clock

	middlewares middleware.Middlewares
}

// Option configures a Client.
type Option func(*Client)

// WithMiddleware adds middleware to the client. Middleware wraps the control-plane
// calls made through the client (create, cancel, signal), in the given order: the
// first middleware is outermost. Task execution is wrapped by middleware configured
// on the worker instead. See the middleware package documentation.
func WithMiddleware(mws ...middleware.Middleware) Option {
	return func(c *Client) {
		c.middlewares = append(c.middlewares, mws...)
	}
}

// New creates a new client for the given backend.
func New(backend engine.Backend, options ...Option) *Client {
	c := &Client{
		backend: backend,
		clock:   clock.New(),
	}

	for _, opt := range options {
		opt(c)
	}

	return c
}

// CreateWorkflowInstance creates a new workflow instance of the given workflow.
func (c *Client) CreateWorkflowInstance(ctx context.Context, options WorkflowInstanceOptions, wf workflow.Workflow, args ...any) (*workflow.Instance, error) {
	workflowName, inputs, err := c.resolveWorkflow(wf, args)
	if err != nil {
		return nil, err
	}

	return c.CreateWorkflowInstanceWithInputs(ctx, options, workflowName, inputs)
}

// resolveWorkflow maps a workflow function (or name) and its arguments to the
// registered name and encoded inputs.
func (c *Client) resolveWorkflow(wf workflow.Workflow, args []any) (string, []payload.Payload, error) {
	var workflowName string

	if name, ok := wf.(string); ok {
		workflowName = name
	} else {
		workflowName = fn.Name(wf)

		// Check arguments if actual workflow function given here
		if err := a.ParamsMatch(wf, args...); err != nil {
			return "", nil, err
		}
	}

	inputs, err := a.ArgsToInputs(c.backend.Options().Converter, args...)
	if err != nil {
		return "", nil, fmt.Errorf("converting arguments: %w", err)
	}

	return workflowName, inputs, nil
}

// prepareStart validates a start request and builds the instance, metadata, and
// initial event. It is shared by create and signal-with-start.
func (c *Client) prepareStart(
	ctx context.Context,
	options *WorkflowInstanceOptions,
	workflowName string,
	inputs []payload.Payload,
) (*workflow.Instance, *history.Event, *workflow.Metadata, error) {
	if err := core.ValidateWorkflowName(workflowName); err != nil {
		return nil, nil, nil, err
	}

	if err := core.ValidateInstanceID(options.InstanceID); err != nil {
		return nil, nil, nil, err
	}

	// Inputs may arrive already encoded (e.g. from the scheduler), bypassing the
	// converter. Enforce the payload-size budget here for that path as well.
	if maxSize := c.backend.Options().MaxPayloadSize; maxSize > 0 {
		for _, in := range inputs {
			if int64(len(in)) > maxSize {
				return nil, nil, nil, fmt.Errorf("%w: %d > %d bytes", converter.ErrPayloadTooLarge, len(in), maxSize)
			}
		}
	}

	if options.Queue == "" {
		options.Queue = workflow.QueueDefault
	}

	if err := core.ValidQueue(options.Queue); err != nil {
		return nil, nil, nil, fmt.Errorf("invalid queue %q: %w", options.Queue, err)
	}

	wfi := core.NewWorkflowInstance(options.InstanceID, uuid.New().String())
	metadata := &workflow.Metadata{}

	// Inject state from any propagators
	for _, propagator := range c.backend.Options().ContextPropagators {
		if err := propagator.Inject(ctx, metadata); err != nil {
			return nil, nil, nil, fmt.Errorf("injecting context to propagate: %w", err)
		}
	}

	startedEvent := history.NewPendingEvent(
		c.clock.Now(),
		history.EventType_WorkflowExecutionStarted,
		&history.ExecutionStartedAttributes{
			Queue:    options.Queue,
			Metadata: metadata,
			Name:     workflowName,
			Inputs:   inputs,
		})

	return wfi, startedEvent, metadata, nil
}

// CreateWorkflowInstanceWithInputs creates a new workflow instance using inputs
// that have already been converted with the backend's converter. It is used by
// components such as the scheduler, which persist encoded inputs and must not
// re-encode them (re-encoding an `any` value can change its representation).
func (c *Client) CreateWorkflowInstanceWithInputs(ctx context.Context, options WorkflowInstanceOptions, workflowName string, inputs []payload.Payload) (*workflow.Instance, error) {
	wfi, startedEvent, metadata, err := c.prepareStart(ctx, &options, workflowName, inputs)
	if err != nil {
		return nil, err
	}

	createParams := &middleware.CreateWorkflowInstanceParams{
		Instance: wfi,
		Queue:    options.Queue,
		Name:     workflowName,
		Inputs:   inputs,
		Metadata: metadata,
	}

	if err := c.middlewares.CreateWorkflowInstance(ctx, createParams, func(ctx context.Context) error {
		if err := c.backend.CreateWorkflowInstance(ctx, wfi, startedEvent); err != nil {
			return fmt.Errorf("creating workflow instance: %w", err)
		}

		return nil
	}); err != nil {
		return nil, err
	}

	c.backend.Options().Logger.Debug(
		"Created workflow instance",
		log.InstanceIDKey, wfi.InstanceID,
		log.ExecutionIDKey, wfi.ExecutionID,
		log.WorkflowNameKey, workflowName,
	)

	c.backend.Metrics().Counter(metrickeys.WorkflowInstanceCreated, metrics.Tags{}, 1)

	return wfi, nil
}

// CancelWorkflowInstance cancels a running workflow instance.
func (c *Client) CancelWorkflowInstance(ctx context.Context, instance *workflow.Instance) error {
	cancellationEvent := history.NewWorkflowCancellationEvent(time.Now())

	return c.middlewares.CancelWorkflowInstance(ctx, instance, func(ctx context.Context) error {
		return c.backend.CancelWorkflowInstance(ctx, instance, cancellationEvent)
	})
}

// SignalWorkflow signals a running workflow instance.
//
// Trust model: any client (or workflow, via the system signal activity) with
// access to this backend can signal any instance by ID — instance IDs are
// identifiers, not secrets, and there is no cross-instance authorization
// boundary. That is fine for single-tenant deployments; for multi-tenant use,
// gate this call (and Cancel/Terminate) behind a per-tenant policy, e.g. with
// client middleware.
func (c *Client) SignalWorkflow(ctx context.Context, instanceID string, name string, arg any) error {
	if err := core.ValidateSignalName(name); err != nil {
		return err
	}

	input, err := c.backend.Options().Converter.To(arg)
	if err != nil {
		return fmt.Errorf("converting arguments: %w", err)
	}

	return c.signalWorkflowWithPayload(ctx, instanceID, name, input)
}

// signalWorkflowWithPayload delivers an already-converted signal payload to one
// instance. It is shared by SignalWorkflow and BatchSignalWorkflow so a batch
// converts the argument once while every item still goes through middleware.
func (c *Client) signalWorkflowWithPayload(ctx context.Context, instanceID string, name string, input payload.Payload) error {
	signalEvent := history.NewPendingEvent(
		c.clock.Now(),
		history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{
			Name: name,
			Arg:  input,
		},
	)

	signalParams := &middleware.SignalWorkflowParams{
		InstanceID: instanceID,
		Name:       name,
		Arg:        input,
	}

	if err := c.middlewares.SignalWorkflow(ctx, signalParams, func(ctx context.Context) error {
		return c.backend.SignalWorkflow(ctx, instanceID, signalEvent)
	}); err != nil {
		return err
	}

	c.backend.Options().Logger.Debug("Signaled workflow instance", log.InstanceIDKey, instanceID)

	return nil
}

// GetWorkflowInstanceState returns the current state of the given workflow instance
func (c *Client) GetWorkflowInstanceState(ctx context.Context, instance *workflow.Instance) (core.WorkflowInstanceState, error) {
	return c.backend.GetWorkflowInstanceState(ctx, instance)
}

// WaitForWorkflowInstance waits for the given workflow instance to finish or until the given timeout has expired.
func (c *Client) WaitForWorkflowInstance(ctx context.Context, instance *workflow.Instance, timeout time.Duration) error {
	if timeout == 0 {
		timeout = time.Second * 20
	}

	b := backoff.ExponentialBackOff{
		InitialInterval:     time.Millisecond * 1,
		MaxInterval:         time.Second * 1,
		Multiplier:          1.5,
		RandomizationFactor: 0.5,
		MaxElapsedTime:      timeout,
		Stop:                backoff.Stop,
		Clock:               c.clock,
	}
	b.Reset()

	ticker := backoff.NewTicker(&b)
	defer ticker.Stop()

	for range ticker.C {
		s, err := c.backend.GetWorkflowInstanceState(ctx, instance)
		if err != nil {
			return fmt.Errorf("getting workflow state: %w", err)
		}

		if s == core.WorkflowInstanceStateFinished || s == core.WorkflowInstanceStateContinuedAsNew {
			return nil
		}
	}

	return errors.New("workflow did not finish in specified timeout")
}

// GetWorkflowResult gets the workflow result for the given workflow result. It first waits for the workflow to finish or until
// the given timeout has expired.
func GetWorkflowResult[T any](ctx context.Context, c *Client, instance *workflow.Instance, timeout time.Duration) (T, error) {
	b := c.backend

	if err := c.WaitForWorkflowInstance(ctx, instance, timeout); err != nil {
		return *new(T), fmt.Errorf("workflow did not finish in time: %w", err)
	}

	// Fast path: fetch only the terminal event (its result/error are promoted onto the
	// instance row), instead of loading the entire history.
	if reader, ok := b.(engine.WorkflowTerminalEventReader); ok {
		event, err := reader.GetWorkflowInstanceTerminalEvent(ctx, instance)
		if err != nil {
			return *new(T), fmt.Errorf("getting workflow result: %w", err)
		}
		if event != nil {
			if result, err, ok := resultFromEvent[T](b, event); ok {
				return result, err
			}
		}
	}

	// Fallback for backends without the capability or legacy instances without a
	// terminal event: scan history backwards for the terminal event.
	h, err := b.GetWorkflowInstanceHistory(ctx, instance, nil)
	if err != nil {
		return *new(T), fmt.Errorf("getting workflow history: %w", err)
	}

	for i := len(h) - 1; i >= 0; i-- {
		if result, err, ok := resultFromEvent[T](b, h[i]); ok {
			return result, err
		}
	}

	return *new(T), errors.New("workflow finished, but could not find result event")
}

// resultFromEvent extracts the result (or terminal error) from a terminal event. The
// bool is false when the event is not terminal.
func resultFromEvent[T any](b engine.Backend, event *history.Event) (T, error, bool) {
	switch event.Type {
	case history.EventType_WorkflowExecutionFinished:
		a := event.Attributes.(*history.ExecutionCompletedAttributes)
		if a.Error != nil {
			return *new(T), workflowerrors.ToError(a.Error), true
		}

		var r T
		if err := b.Options().Converter.From(a.Result, &r); err != nil {
			return *new(T), fmt.Errorf("converting result: %w", err), true
		}
		return r, nil, true

	case history.EventType_WorkflowExecutionContinuedAsNew:
		a := event.Attributes.(*history.ExecutionContinuedAsNewAttributes)

		var r T
		if err := b.Options().Converter.From(a.Result, &r); err != nil {
			return *new(T), fmt.Errorf("converting result: %w", err), true
		}
		return r, nil, true

	case history.EventType_WorkflowExecutionCanceled:
		return *new(T), ErrWorkflowCanceled, true

	case history.EventType_WorkflowExecutionTerminated:
		return *new(T), ErrWorkflowTerminated, true
	}

	return *new(T), nil, false
}

// RemoveWorkflowInstance removes the given workflow instance from the backend.
//
// Instance needs to be in a completed state.
func (c *Client) RemoveWorkflowInstance(ctx context.Context, instance *core.WorkflowInstance) error {
	params := &middleware.RemoveWorkflowInstanceParams{Instance: instance}

	return c.middlewares.RemoveWorkflowInstance(ctx, params, func(ctx context.Context) error {
		return c.backend.RemoveWorkflowInstance(ctx, instance)
	})
}

// RemoveWorkflowInstances removes completed workflow instances from the backend.
func (c *Client) RemoveWorkflowInstances(ctx context.Context, options ...engine.RemovalOption) error {
	params := &middleware.RemoveWorkflowInstancesParams{Options: options}

	return c.middlewares.RemoveWorkflowInstances(ctx, params, func(ctx context.Context) error {
		return c.backend.RemoveWorkflowInstances(ctx, options...)
	})
}
