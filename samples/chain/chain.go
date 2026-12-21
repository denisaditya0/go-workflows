package main

import (
	"context"
	"log"
	"time"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/middleware"
	"github.com/denisaditya0/go-workflows/v2/middleware/chain"
	"github.com/denisaditya0/go-workflows/v2/samples"
	"github.com/denisaditya0/go-workflows/v2/worker"
)

const (
	chainID = "order-fulfillment"
	orderID = "order-1001"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := samples.GetBackend("chain", true)

	// Register the rule in-process. It is not persisted: every process that
	// should apply it must register it. PrepareOrder never references ShipOrder.
	rules := chain.NewRules(b.Options().Converter)
	if err := rules.Register(chain.ChainSpec{
		ID:     chainID,
		Source: PrepareOrder,
		Target: ShipOrder,
		Args:   []any{orderID},
	}); err != nil {
		panic(err)
	}

	// The hook observes terminal workflow events and starts the target. Attaching
	// it to the worker means the same process that completes the source hands off
	// to the target.
	hook := chain.NewHook(b, rules)
	defer hook.Close()

	opts := worker.DefaultOptions
	opts.Hooks = middleware.Hooks{hook}

	w := worker.New(b, &opts)
	w.RegisterWorkflow(PrepareOrder)
	w.RegisterWorkflow(ShipOrder)
	w.RegisterActivity(RecordShipment)

	if err := w.Start(ctx); err != nil {
		panic(err)
	}

	c := client.New(b)

	src, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: orderID,
	}, PrepareOrder, orderID)
	if err != nil {
		panic(err)
	}

	result, err := client.GetWorkflowResult[string](ctx, c, src, 10*time.Second)
	if err != nil {
		panic(err)
	}
	log.Println("source workflow finished. Result:", result)
	log.Println("waiting for chain to start target", "target_instance", chain.InstanceID(chainID, orderID))

	select {
	case shippedOrder := <-shipped:
		log.Println("chained target ran. Shipped order:", shippedOrder)
	case <-time.After(10 * time.Second):
		log.Fatal("chained target did not run within the timeout")
	}

	cancel()
	if err := w.WaitForCompletion(); err != nil {
		log.Println("stopping worker:", err)
	}
}
