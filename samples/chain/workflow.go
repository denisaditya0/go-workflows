package main

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/activity"
	"github.com/denisaditya0/go-workflows/v2/workflow"
)

// shipped receives the order ID once the chained target runs. The sample is a
// single process, so a channel is enough to observe the hand-off.
var shipped = make(chan string, 1)

// PrepareOrder is the source workflow. It knows nothing about ShipOrder: the
// succession rule is registered on the worker, outside this code.
func PrepareOrder(ctx workflow.Context, orderID string) (string, error) {
	workflow.Logger(ctx).Info("preparing order", "order", orderID)
	return "prepared:" + orderID, nil
}

// ShipOrder is the target workflow, started by the chain hook after PrepareOrder
// completes. It is an ordinary top-level workflow, not a subworkflow.
func ShipOrder(ctx workflow.Context, orderID string) (string, error) {
	workflow.Logger(ctx).Info("shipping order", "order", orderID)

	if _, err := workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, RecordShipment, orderID).Get(ctx); err != nil {
		return "", err
	}

	return "shipped:" + orderID, nil
}

// RecordShipment is an activity that reports the hand-off to the sample.
func RecordShipment(ctx context.Context, orderID string) (string, error) {
	activity.Logger(ctx).Info("recording shipment", "order", orderID)

	select {
	case shipped <- orderID:
	default:
	}

	return orderID, nil
}
