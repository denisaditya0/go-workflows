package worker

import (
	"context"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/internal/schedulerengine"
)

// ErrSchedulesNotSupported is returned by NewScheduler when the backend does not
// implement backend.ScheduleStore.
var ErrSchedulesNotSupported = schedulerengine.ErrSchedulesNotSupported

// Scheduler is a standalone schedule firing loop. It is for a dedicated process
// that only fires schedules; an embedded worker starts the same loop through
// Options.Scheduler. Schedule definitions are managed with client.Schedules().
type Scheduler struct {
	engine *schedulerengine.Engine
}

// NewScheduler creates a standalone firing loop. It returns
// ErrSchedulesNotSupported when the backend cannot store schedules. clientOptions
// configure the client used to create instances, so middleware applies to
// scheduled launches exactly as it does to any other create.
func NewScheduler(b backend.Backend, options *ScheduleOptions, clientOptions ...client.Option) (*Scheduler, error) {
	c := client.New(b, clientOptions...)

	engine, err := schedulerengine.New(b, scheduledInstanceStarter(c), schedulerEngineOptions(options))
	if err != nil {
		return nil, err
	}

	return &Scheduler{engine: engine}, nil
}

// Start begins the firing loop. Cancel ctx or call Stop to shut it down.
func (s *Scheduler) Start(ctx context.Context) error {
	return s.engine.Start(ctx)
}

// Stop cancels the firing loop. It is safe to call multiple times.
func (s *Scheduler) Stop() {
	s.engine.Stop()
}

// WaitForCompletion waits for the firing loop to exit.
func (s *Scheduler) WaitForCompletion() error {
	return s.engine.WaitForCompletion()
}

// schedulerEngineOptions maps the public schedule options onto the engine's.
func schedulerEngineOptions(options *ScheduleOptions) *schedulerengine.Options {
	if options == nil {
		return nil
	}

	return &schedulerengine.Options{
		PollInterval:  options.PollInterval,
		LeaseDuration: options.LeaseDuration,
		BatchSize:     options.BatchSize,
	}
}
