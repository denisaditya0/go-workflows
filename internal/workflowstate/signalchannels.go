package workflowstate

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/backend/payload"
	"github.com/denisaditya0/go-workflows/internal/contextvalue"
	"github.com/denisaditya0/go-workflows/internal/sync"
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
	wf.signalChannels[name] = &signalChannel{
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

	// Check for any pending signals, if there are, send to the channel in arrival order
	pendingSignals, ok := wf.pendingSignals[name]
	if ok {
		for _, payload := range pendingSignals {
			var s T
			if err := converter.From(payload, &s); err != nil {
				panic(err)
			}

			c.SendNonblocking(s)
		}

		delete(wf.pendingSignals, name)
	}

	return c
}
