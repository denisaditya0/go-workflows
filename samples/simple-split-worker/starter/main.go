package main

import (
	"context"
	"log"

	"github.com/denisaditya0/go-workflows/client"
	"github.com/denisaditya0/go-workflows/samples"
	simple_split_worker "github.com/denisaditya0/go-workflows/samples/simple-split-worker"
	"uuid"
)

func main() {
	ctx := context.Background()

	b := samples.GetBackend("simple-split", false)

	// Start workflow via client
	c := client.New(b)
	startWorkflow(ctx, c)
}

func startWorkflow(ctx context.Context, c *client.Client) {
	wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.New().String(),
	}, simple_split_worker.Workflow1, "Hello world "+uuid.New().String())
	if err != nil {
		panic("could not start workflow")
	}

	log.Println("Started workflow", wf.InstanceID)
}
