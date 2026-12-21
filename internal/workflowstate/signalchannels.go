package workflowstate

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/v2/internal/sync"
)

func ReceiveSignal(wf *WfState, name string, arg payload.Payload) error {
	sc, ok := wf.signalChannels[name]
	if ok {
		return sc.receive(arg)
	}

	ps, ok := wf.pendingSignals[name]
	if !ok {
		ps = []payload.Payload{}
		wf.pendingSignals[name] = ps
	}

	wf.pendingSignals[name] = append(ps, arg)
	return nil
}

func GetSignalChannel[T any](ctx sync.Context, wf *WfState, name string) sync.Channel[T] {
	// Check for existing channel, if exists return
	sc, ok := wf.signalChannels[name]
	if ok {
		return sc.channel.(sync.Channel[T])
	}

	// Otherwise, create new channel. Unbounded so a burst of signals can never be
	// dropped or deadlock the workflow trying to queue them.
	c := sync.NewUnboundedChannel[T]()

	converter := contextvalue.Converter(ctx)

	// Add channel to map
	sc = &signalChannel{
		receive: func(input payload.Payload) error {
			var t T
			if err := converter.From(input, &t); err != nil {
				return fmt.Errorf("decoding signal %q: %w", name, err)
			}

			// Channel is unbounded, so sending cannot fail or block.
			c.SendNonblocking(t)
			return nil
		},
		channel: c,
	}
	wf.signalChannels[name] = sc

	// Check for any pending signals, if there are, send to the channel in arrival
	// order. A decode failure is recorded on the workflow state (the executor
	// turns it into a task error) instead of panicking the worker; the offending
	// signal is skipped so later signals still arrive.
	pendingSignals, ok := wf.pendingSignals[name]
	if ok {
		for _, payload := range pendingSignals {
			if err := sc.receive(payload); err != nil {
				wf.SetSignalError(err)
			}
		}

		delete(wf.pendingSignals, name)
	}

	return c
}
