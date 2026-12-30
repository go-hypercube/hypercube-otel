package otel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/apptest"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/web"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// tracedJob starts a nested span using the actual worker execution context.
type tracedJob struct {
	// provider is borrowed from the owning test.
	provider *sdktrace.TracerProvider
	// handled notifies the test without sleeps.
	handled chan struct{}
}

// Name supplies the registered job name.
func (tracedJob) Name() string { return "integration" }

// Handle checks that a real queued handler can nest telemetry under its consumer.
func (j tracedJob) Handle(ctx context.Context, _ *job.App, _ []byte) error {
	_, span := j.provider.Tracer("test").Start(ctx, "nested-handler")
	span.End()
	close(j.handled)
	return nil
}

// TestHTTPRequestToQueuedExecution verifies the real framework and adapter compose end to end.
func TestHTTPRequestToQueuedExecution(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	instrumentation, err := New(Options{TracerProvider: tp, Operations: []string{"integration"}, Queues: []string{"default"}})
	if err != nil {
		t.Fatal(err)
	}
	harness := apptest.New(t, apptest.Options{App: app.Options{Instrumentation: instrumentation}})
	handled := make(chan struct{})
	if err := harness.App.RegisterJob(tracedJob{provider: tp, handled: handled}); err != nil {
		t.Fatal(err)
	}
	server := web.New(harness.App)
	server.API("/api", func(r *web.Router) {
		r.Get("/dispatch/{id}", func(c *web.Context) error {
			return harness.App.Dispatch(c.Request.Context(), "integration", []byte("private-payload"), job.DispatchConfig{})
		})
	})
	handler, err := server.Handler(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	exporter.Reset()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/dispatch/private-id?token=private-token", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d", response.Code)
	}
	workerCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- harness.App.Worker(workerCtx, app.WorkerOptions{QueueName: "default"}) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not join")
		}
	}()
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("queued handler did not run")
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		done <- nil
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not finish settlement")
	}
	spans := exporter.GetSpans()
	var request, producer, consumer, nested tracetest.SpanStub
	for _, span := range spans {
		switch span.Name {
		case "GET /api/dispatch/{id}":
			request = span
		case "nested-handler":
			nested = span
		}
		if hasAttribute(span.Attributes, "hypercube.operation", "integration") {
			if hasAttribute(span.Attributes, "hypercube.operation.kind", "producer") {
				producer = span
			}
			if hasAttribute(span.Attributes, "hypercube.operation.kind", "consumer") {
				consumer = span
			}
		}
	}
	if !request.SpanContext.IsValid() || !producer.SpanContext.IsValid() || !consumer.SpanContext.IsValid() || !nested.SpanContext.IsValid() {
		t.Fatal("missing request, producer, consumer or nested span")
	}
	if producer.Parent.SpanID() != request.SpanContext.SpanID() || consumer.Parent.SpanID() != producer.SpanContext.SpanID() || nested.Parent.SpanID() != consumer.SpanContext.SpanID() {
		t.Fatal("framework trace relationships lost")
	}
}

// hasAttribute checks an exported scalar without retaining application objects.
func hasAttribute(attributes []attribute.KeyValue, key, value string) bool {
	for _, a := range attributes {
		if string(a.Key) == key && a.Value.AsString() == value {
			return true
		}
	}
	return false
}
