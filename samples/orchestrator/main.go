package main

import (
	"context"
	"log"
	"time"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/engine"
	"github.com/denisaditya0/go-workflows/v2/samples"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"

	"uuid"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backend := samples.GetBackend("orchestrator", true, engine.WithWorkerName("orchestrator-worker"))

	// A single process can compose the two planes directly: the worker runs
	// tasks, the client writes them.
	w := worker.New(backend, nil)
	if err := w.RegisterWorkflow(SimpleWorkflow); err != nil {
		panic("could not register workflow: " + err.Error())
	}
	if err := w.RegisterActivity(ProcessMessage); err != nil {
		panic("could not register activity: " + err.Error())
	}

	c := client.New(backend)

	if err := w.Start(ctx); err != nil {
		panic("could not start worker: " + err.Error())
	}

	instanceID := uuid.New().String()

	instance, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: instanceID,
	}, SimpleWorkflow, "Hello from a single process!")
	if err != nil {
		panic("could not create workflow instance: " + err.Error())
	}

	result, err := client.GetWorkflowResult[string](ctx, c, instance, 10*time.Second)
	if err != nil {
		panic("error getting workflow result: " + err.Error())
	}

	log.Printf("Workflow result: %s\n", result)

	cancel()

	if err := w.WaitForCompletion(); err != nil {
		panic("could not stop worker: " + err.Error())
	}
}

// SimpleWorkflow is a basic workflow that calls an activity and returns its result
func SimpleWorkflow(ctx workflow.Context, message string) (string, error) {
	f := workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, ProcessMessage, message)

	result, err := f.Get(ctx)
	if err != nil {
		return "", err
	}

	return result, nil
}

// ProcessMessage is a simple activity that processes a message
func ProcessMessage(ctx context.Context, message string) (string, error) {
	return message + " (processed by activity)", nil
}
