package otlp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/observe"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
)

// TestOwnedRuntimeExportsAndShutsDown verifies real OTLP requests and bounded cleanup.
func TestOwnedRuntimeExportsAndShutsDown(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	r, err := New(context.Background(), Config{ServiceName: "test", TraceOptions: []otlptracehttp.Option{otlptracehttp.WithEndpointURL(server.URL), otlptracehttp.WithHTTPClient(&http.Client{Transport: suppressionTransport{testing: t}})}, MetricOptions: []otlpmetrichttp.Option{otlpmetrichttp.WithEndpointURL(server.URL), otlpmetrichttp.WithHTTPClient(&http.Client{Transport: suppressionTransport{testing: t}})}})
	if err != nil {
		t.Fatal(err)
	}
	_, s := observe.Start(context.Background(), r, observe.Operation{Component: "test", Name: "operation", Kind: "internal"})
	s.End(observe.Result{Outcome: "success"})
	if err := r.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if requests.Load() < 2 {
		t.Fatalf("expected traces and metrics requests; got %d", requests.Load())
	}
	if err := r.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestInvalidConfigAcquiresNothing verifies validation precedes exporter startup.
func TestInvalidConfigAcquiresNothing(t *testing.T) {
	if _, err := New(context.Background(), Config{}); err == nil {
		t.Fatal("missing service accepted")
	}
}

// suppressionTransport verifies recursion protection before using a real network transport.
type suppressionTransport struct {
	// testing owns the assertion for the exporter worker.
	testing *testing.T
}

// RoundTrip checks that exporter-owned work has an explicit suppression marker.
func (s suppressionTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if !event.Suppressed(request.Context()) {
		s.testing.Error("exporter transport work was not suppressed")
	}
	return http.DefaultTransport.RoundTrip(request)
}
