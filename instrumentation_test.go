package otel

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/observe"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestPropagationAndPrivateOutcomes checks exported relationships and safe diagnostics.
func TestPropagationAndPrivateOutcomes(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	i, err := New(Options{TracerProvider: tp, MeterProvider: mp})
	if err != nil {
		t.Fatal(err)
	}
	ctx, parent := observe.Start(context.Background(), i, observe.Operation{Component: "http", Name: "request", Kind: "server", Method: "GET"})
	carrier := map[string]string{}
	i.Inject(ctx, carrier)
	carrier["baggage"] = "password=secret"
	remote := i.Extract(context.Background(), carrier)
	_, child := observe.Start(remote, i, observe.Operation{Component: "job", Name: "run", Kind: "consumer"})
	child.End(result(errors.New("secret-payload")))
	parent.End(observe.Result{Outcome: "success", Route: "/users/{id}", Status: 200})
	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans=%d", len(spans))
	}
	if spans[0].Parent.SpanID() != spans[1].SpanContext.SpanID() {
		t.Fatal("consumer lost producer parent")
	}
	for _, span := range spans {
		for _, a := range span.Attributes {
			if strings.Contains(a.Value.AsString(), "secret") {
				t.Fatal("secret exported")
			}
		}
	}
	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &metrics); err != nil {
		t.Fatal(err)
	}
	if len(metrics.ScopeMetrics) == 0 {
		t.Fatal("no metrics")
	}
	if !trace.SpanContextFromContext(remote).IsRemote() {
		t.Fatal("extracted parent is not remote")
	}
	parent.End(observe.Result{Outcome: "error"})
	if len(exp.GetSpans()) != 2 {
		t.Fatal("duplicate completion")
	}
	if err := i.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, stillOwned := tp.Tracer("caller").Start(context.Background(), "still-usable")
	stillOwned.End()
	if len(exp.GetSpans()) != 3 {
		t.Fatal("borrowed provider closed")
	}
}

// TestUnconfiguredJobNameIsNormalized prevents attacker-controlled message names in telemetry.
func TestUnconfiguredJobNameIsNormalized(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	i, _ := New(Options{TracerProvider: tp})
	_, s := observe.Start(context.Background(), i, observe.Operation{Component: "job", Name: "secret-user-supplied-job", Kind: "consumer"})
	s.End(observe.Result{Outcome: "success"})
	for _, a := range exp.GetSpans()[0].Attributes {
		if strings.Contains(a.Value.AsString(), "secret") {
			t.Fatal("unconfigured name exported")
		}
	}
}
