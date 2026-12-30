// Command otlp demonstrates explicitly owned telemetry setup and shutdown.
package main

import (
	"context"
	"log"

	"github.com/go-hypercube/go-hypercube/observe"
	"github.com/go-hypercube/hypercube-otel/otlp"
)

// main records a sample operation and flushes owned telemetry before exit.
func main() {
	runtime, err := otlp.New(context.Background(), otlp.Config{ServiceName: "hypercube-example"})
	if err != nil {
		log.Fatal(err)
	}
	_, scope := observe.Start(context.Background(), runtime, observe.Operation{Component: "example", Name: "run", Kind: observe.KindInternal})
	scope.End(observe.Result{Outcome: observe.OutcomeSuccess})
	if err := runtime.Shutdown(context.Background()); err != nil {
		log.Print("telemetry shutdown failed")
	}
}
