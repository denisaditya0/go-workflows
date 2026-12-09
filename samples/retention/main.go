// Shows time-based retention: the worker's cleaner removes terminal instances
// once they have been finished longer than the configured period.
//
//	docker compose up -d && go run ./samples/retention
package main

import (
	"context"
	"log"
	"time"

	"github.com/denisaditya0/go-workflows/backend"
	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/diag"
	"github.com/denisaditya0/go-workflows/samples"
	"github.com/denisaditya0/go-workflows/worker"
	"github.com/denisaditya0/go-workflows/workflow"
	"uuid"
)

func Cleanup(ctx workflow.Context) error {
	return nil
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := samples.GetBackend("retention", true,
		backend.WithRetentionPeriod(2*time.Second),
		backend.WithRetentionCleanInterval(500*time.Millisecond),
	)

	w := worker.New(b, nil)
	if err := w.RegisterWorkflow(Cleanup); err != nil {
		panic(err)
	}
	if err := w.Start(ctx); err != nil {
		panic(err)
	}

	c := client.New(b)
	instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.New().String(),
	}, Cleanup)
	if err != nil {
		panic(err)
	}
	if err := c.WaitForWorkflowInstance(ctx, instance, 5*time.Second); err != nil {
		panic(err)
	}
	log.Println("workflow finished; waiting for retention...")

	deadline := time.Now().Add(10 * time.Second)
	for {
		instances, err := c.ListWorkflowInstances(ctx, diag.InstanceFilter{}, "", "", 10)
		if err != nil {
			panic(err)
		}
		if len(instances) == 0 {
			log.Println("retention removed the instance")
			break
		}
		if time.Now().After(deadline) {
			log.Fatalf("instance still present after 10s: %d", len(instances))
		}
		time.Sleep(250 * time.Millisecond)
	}

	// Manual removal is also available:
	//   c.RemoveWorkflowInstance(ctx, instance)
	//   c.RemoveWorkflowInstances(ctx, backend.RemoveFinishedBefore(time.Now()))

	cancel()
	if err := w.WaitForCompletion(); err != nil {
		log.Println("worker shutdown:", err)
	}
}
