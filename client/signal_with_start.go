package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/history"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/engine/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/common/log"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// ErrSignalWithStartNotSupported is returned by SignalWithStart when the backend
// does not implement engine.WorkflowSignalWithStarter.
var ErrSignalWithStartNotSupported = errors.New("signal-with-start is not supported by the backend")

// SignalWithStart starts a workflow and delivers a signal in one atomic backend
// operation: if the instance already has an active execution, the signal is
// delivered to it instead of starting another one. The returned instance is the
// execution that received the signal.
func (c *Client) SignalWithStart(
	ctx context.Context,
	options WorkflowInstanceOptions,
	wf workflow.Workflow,
	args []any,
	signalName string,
	signalArg any,
) (*workflow.Instance, error) {
	workflowName, inputs, err := c.resolveWorkflow(wf, args)
	if err != nil {
		return nil, err
	}

	signalPayload, err := c.backend.Options().Converter.To(signalArg)
	if err != nil {
		return nil, fmt.Errorf("converting signal argument: %w", err)
	}

	return c.SignalWithStartWithInputs(ctx, options, workflowName, inputs, signalName, signalPayload)
}

// SignalWithStartWithInputs is SignalWithStart for already-encoded inputs and
// signal payload. It is used by callers that persist encoded payloads (for
// example a scheduler) and must not re-encode them.
func (c *Client) SignalWithStartWithInputs(
	ctx context.Context,
	options WorkflowInstanceOptions,
	workflowName string,
	inputs []payload.Payload,
	signalName string,
	signalPayload payload.Payload,
) (*workflow.Instance, error) {
	if err := core.ValidateSignalName(signalName); err != nil {
		return nil, err
	}

	sw, ok := c.backend.(engine.WorkflowSignalWithStarter)
	if !ok {
		return nil, ErrSignalWithStartNotSupported
	}

	wfi, startedEvent, metadata, err := c.prepareStart(ctx, &options, workflowName, inputs)
	if err != nil {
		return nil, err
	}

	signalEvent := history.NewPendingEvent(
		c.clock.Now(),
		history.EventType_SignalReceived,
		&history.SignalReceivedAttributes{
			Name: signalName,
			Arg:  signalPayload,
		},
	)

	params := &middleware.SignalWithStartParams{
		Instance:      wfi,
		Queue:         options.Queue,
		Name:          workflowName,
		Inputs:        inputs,
		Metadata:      metadata,
		SignalName:    signalName,
		SignalPayload: signalPayload,
	}

	if err := c.middlewares.SignalWithStart(ctx, params, func(ctx context.Context) error {
		target, created, err := sw.SignalWithStart(ctx, wfi, startedEvent, signalEvent)
		if err != nil {
			return fmt.Errorf("signaling and starting workflow: %w", err)
		}

		params.Target = target
		params.Created = created
		return nil
	}); err != nil {
		return nil, err
	}

	target := params.Target
	if target == nil {
		target = wfi
	}

	if params.Created {
		c.backend.Metrics().Counter(metrickeys.WorkflowInstanceCreated, metrics.Tags{}, 1)
	}

	c.backend.Options().Logger.Debug(
		"Signaled or started workflow instance",
		log.InstanceIDKey, target.InstanceID,
		log.ExecutionIDKey, target.ExecutionID,
		log.WorkflowNameKey, workflowName,
		"created", params.Created,
	)

	return target, nil
}
