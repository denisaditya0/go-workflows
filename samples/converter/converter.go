package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/denisaditya0/go-workflows/v2/backend"
	"github.com/denisaditya0/go-workflows/v2/backend/converter"
	"github.com/denisaditya0/go-workflows/v2/backend/payload"
	"github.com/denisaditya0/go-workflows/v2/client"
	"github.com/denisaditya0/go-workflows/v2/samples"
	"github.com/denisaditya0/go-workflows/v2/worker"

	"uuid"
)

// CustomConverter demonstrates implementing converter.Converter with gob
// instead of the default JSON encoding.
//
// Warning: gob can panic (not just return an error) on malformed or
// attacker-controlled input, and it reconstructs Go values without any
// validation. This sample recovers from panics so a poisoned payload fails as
// an error rather than crashing the worker, but gob should only be used when
// both ends of the pipeline are trusted. For anything else, stay with the
// default JSON converter or another format with strict, error-returning
// decoders.
type CustomConverter struct {
}

var _ converter.Converter = (*CustomConverter)(nil)

func (*CustomConverter) From(data payload.Payload, v interface{}) (err error) {
	// gob.Decode can panic on malicious input; convert that to an error so a
	// bad payload fails the task instead of taking down the process.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("gob decode panicked (untrusted payload?): %v", r)
		}
	}()
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

func (*CustomConverter) To(v interface{}) (payload.Payload, error) {
	var buf bytes.Buffer

	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	b := samples.GetBackend("converter", true, backend.WithConverter(&CustomConverter{}))

	// Run worker
	w := RunWorker(ctx, b)

	// Start workflow via client
	c := client.New(b)

	runWorkflow(ctx, c)

	cancel()

	if err := w.WaitForCompletion(); err != nil {
		panic("could not stop worker" + err.Error())
	}

	// wait for sigint signal
	sigint := make(chan os.Signal, 1)
	signal.Notify(sigint, os.Interrupt)
	<-sigint
}

func runWorkflow(ctx context.Context, c *client.Client) {
	wf, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{
		InstanceID: uuid.New().String(),
	}, Workflow1, "Hello world"+uuid.New().String(), 42, Inputs{
		Msg:   "",
		Times: 0,
	})
	if err != nil {
		log.Fatal(err)
		panic("could not start workflow")
	}

	result, err := client.GetWorkflowResult[int](ctx, c, wf, time.Second*10)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Workflow finished. Result:", result)
}

func RunWorker(ctx context.Context, mb backend.Backend) *worker.Worker {
	w := worker.New(mb, nil)

	w.RegisterWorkflow(Workflow1)

	w.RegisterActivity(Activity1)
	w.RegisterActivity(Activity2)

	if err := w.Start(ctx); err != nil {
		panic("could not start worker")
	}

	return w
}
