package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/internal/pgenv"
	"github.com/denisaditya0/go-workflows/v2/worker"
	"github.com/denisaditya0/go-workflows/v2/workflow"

	"github.com/denisaditya0/go-workflows/v2/backend/postgres"
)

// Workflow demonstrates accessing workflow info including history length
func Workflow(ctx workflow.Context) error {
	// Get workflow info at the start
	info := workflow.InstanceExecutionDetails(ctx)
	logger := workflow.Logger(ctx)
	logger.Info("Workflow started", "historyLength", info.HistoryLength)

	// Execute an activity
	_, err := workflow.ExecuteActivity[any](ctx, workflow.DefaultActivityOptions, Activity).Get(ctx)
	if err != nil {
		return err
	}

	// Check history length again after activity
	info = workflow.InstanceExecutionDetails(ctx)
	logger.Info("After activity execution", "historyLength", info.HistoryLength)

	// Execute another activity
	_, err = workflow.ExecuteActivity[any](ctx, workflow.DefaultActivityOptions, Activity).Get(ctx)
	if err != nil {
		return err
	}

	// Check history length again
	info = workflow.InstanceExecutionDetails(ctx)
	logger.Info("After second activity", "historyLength", info.HistoryLength)

	return nil
}

func Activity(ctx context.Context) error {
	log.Println("Activity executed")
	return nil
}

func main() {
	ctx := context.Background()

	// Create Postgres backend (connection settings from POSTGRES_* env vars or
	// the repository .env file; see .env.example)
	cfg := pgenv.MustLoad()
	b := postgres.NewPostgresBackend(cfg.Host, cfg.Port, cfg.User, cfg.Password, "postgres")

	// Create worker
	w := worker.New(b, nil)

	// Register workflow and activity
	w.RegisterWorkflow(Workflow)
	w.RegisterActivity(Activity)

	// Start worker
	if err := w.Start(ctx); err != nil {
		panic(err)
	}

	// Create client
	c := client.New(b)

	// Create workflow instance
	wfi, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: "workflow-info-demo",
	}, Workflow)
	if err != nil {
		panic(err)
	}

	fmt.Println("Created workflow instance:", wfi.InstanceID)

	// Wait for result (10 second timeout)
	err = c.WaitForWorkflowInstance(ctx, wfi, 10*time.Second)
	if err != nil {
		panic(err)
	}

	fmt.Println("Workflow completed successfully!")
	fmt.Println("Check the logs above to see how the history length increased as the workflow executed.")
}
