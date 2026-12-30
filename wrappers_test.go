package otel

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/observe"
	"github.com/go-hypercube/go-hypercube/queue"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// roundTripFunc adapts a deterministic HTTP test transport.
type roundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip invokes the test callback.
func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestTransportOwnership proves propagation never mutates the caller's headers.
func TestTransportOwnership(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	i, err := New(Options{TracerProvider: tp})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.invalid/private?token=secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	transport := i.Transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("traceparent") == "" {
			t.Error("missing propagation")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("private-body")), Header: make(http.Header)}, nil
	}))
	response, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if req.Header.Get("traceparent") != "" {
		t.Fatal("caller headers mutated")
	}
	if len(exp.GetSpans()) != 0 {
		t.Fatal("span ended before stream")
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if len(exp.GetSpans()) != 1 {
		t.Fatal("span did not finish")
	}
	for _, a := range exp.GetSpans()[0].Attributes {
		if strings.Contains(a.Value.AsString(), "secret") {
			t.Fatal("URL leaked")
		}
	}
}

// missCache supplies unimplemented methods through an embedded interface unused by this test.
type missCache struct{ cache.Cache }

// Get simulates a normal cache miss.
func (missCache) Get(context.Context, string) (string, error) { return "", cache.ErrNotFound }

// TestCacheMissAndCapabilities verifies misses and absent locking capabilities.
func TestCacheMissAndCapabilities(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	i, err := New(Options{TracerProvider: tp})
	if err != nil {
		t.Fatal(err)
	}
	wrapped := i.Cache(missCache{})
	if _, ok := wrapped.(cache.Locker); !ok {
		t.Fatal("wrapper lost locking capability")
	}
	_, err = wrapped.Get(context.Background(), "secret")
	if !errors.Is(err, cache.ErrNotFound) {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatal("missing observation")
	}
	found := false
	for _, a := range spans[0].Attributes {
		if string(a.Key) == "hypercube.outcome" && a.Value.AsString() == "miss" {
			found = true
		}
	}
	if !found {
		t.Fatal("miss was classified as a failure")
	}
}

// TestBroadcastFanoutLinks verifies consumers link to producer context.
func TestBroadcastFanoutLinks(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	i, _ := New(Options{TracerProvider: tp})
	ctx, p := observe.Start(context.Background(), i, observe.Operation{Component: "broadcast", Name: "publish", Kind: "producer"})
	carrier := map[string]string{}
	i.Inject(ctx, carrier)
	_, c := observe.Start(i.Extract(context.Background(), carrier), i, observe.Operation{Component: "broadcast", Name: "process", Kind: "consumer"})
	c.End(observe.Result{Outcome: "success"})
	p.End(observe.Result{Outcome: "success"})
	spans := exp.GetSpans()
	if len(spans) != 2 || len(spans[0].Links) != 1 || spans[0].Parent.IsValid() {
		t.Fatal("fanout did not use a linked root")
	}
}

// upgradeStream models the writable response body guaranteed for protocol upgrades.
type upgradeStream struct{ strings.Reader }

// Write delegates a successful bidirectional stream write.
func (*upgradeStream) Write(p []byte) (int, error) { return len(p), nil }

// Close releases the test stream.
func (*upgradeStream) Close() error { return nil }

// TestTransportPreservesUpgradeWriter verifies writable upgrade streams stay writable.
func TestTransportPreservesUpgradeWriter(t *testing.T) {
	i, _ := New(Options{})
	transport := i.Transport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusSwitchingProtocols, Body: &upgradeStream{}}, nil
	}))
	request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.invalid", nil)
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	writer, ok := response.Body.(io.Writer)
	if !ok {
		t.Fatal("upgrade lost write capability")
	}
	if _, err := writer.Write([]byte("frame")); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
}

// panicPropagator simulates a broken caller-supplied propagation implementation.
type panicPropagator struct{}

// Inject deliberately panics after an attempted partial mutation.
func (panicPropagator) Inject(_ context.Context, c propagation.TextMapCarrier) {
	c.Set("traceparent", "partial")
	panic("private-propagator-error")
}

// Extract leaves context unchanged.
func (panicPropagator) Extract(ctx context.Context, _ propagation.TextMapCarrier) context.Context {
	return ctx
}

// Fields supplies the declared W3C header.
func (panicPropagator) Fields() []string { return []string{"traceparent"} }

// TestTransportIsolatesPropagationPanic preserves business requests on observer failure.
func TestTransportIsolatesPropagationPanic(t *testing.T) {
	i, _ := New(Options{Propagator: panicPropagator{}})
	calls := 0
	transport := i.Transport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Header.Get("traceparent") != "" {
			t.Error("partial propagation escaped")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}))
	request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.invalid", nil)
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatal("business request lost")
	}
	_ = response.Body.Close()
}

// panicStats supplies a broken collaborator to exercise SDK callback isolation.
type panicStats struct{ queue.StatsProvider }

// Stats deliberately panics without producing a usable snapshot.
func (panicStats) Stats(context.Context, string) (queue.QueueStats, error) {
	panic("private-statistics-diagnostic")
}

// TestQueueCallbackIsolatesProviderPanic keeps collection alive and omits invalid zero observations.
func TestQueueCallbackIsolatesProviderPanic(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	i, err := New(Options{MeterProvider: provider, Queues: []string{"jobs"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := i.ObserveQueues(panicStats{}, []string{"jobs"}); err != nil {
		t.Fatal(err)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "hypercube.queue.messages" {
				if gauge, ok := m.Data.(metricdata.Gauge[int64]); ok && len(gauge.DataPoints) != 0 {
					t.Fatal("failed snapshot reported zeros")
				}
			}
		}
	}
	if err := i.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}
