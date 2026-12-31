package otel

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/job/payload"
	memory "github.com/go-hypercube/hypercube-queue-memory"
	_ "github.com/mattn/go-sqlite3"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-hypercube/go-hypercube/outbox"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// backlog supplies deterministic snapshots to the metric callback.
type backlog struct {
	// fail requests a collection error.
	fail bool
}

// Stats returns metadata only and checks collection has a bounded deadline.
func (p *backlog) Stats(ctx context.Context) (outbox.Stats, error) {
	if _, ok := ctx.Deadline(); !ok {
		return outbox.Stats{}, errors.New("missing deadline")
	}
	if p.fail {
		return outbox.Stats{}, errors.New("PRIVATE")
	}
	return outbox.Stats{Pending: 3, Blocked: 1, OldestPending: time.Now().Add(-time.Minute)}, nil
}

// TestObserveOutbox checks metric collection failure and owned registration shutdown.
func TestObserveOutbox(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	i, err := New(Options{MeterProvider: provider, Operations: []string{"orders"}})
	if err != nil {
		t.Fatal(err)
	}
	p := &backlog{}
	if err := i.ObserveOutbox("orders", p); err != nil {
		t.Fatal(err)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "hypercube.outbox.messages" || m.Name == "hypercube.outbox.oldest_unsent_age" {
				found++
			}
		}
	}
	if found != 2 {
		t.Fatalf("found %d outbox metrics", found)
	}
	p.fail = true
	if err := reader.Collect(t.Context(), &data); err == nil {
		t.Fatal("failed snapshot reported success")
	}
	if err := i.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := i.ObserveOutbox("orders", p); err == nil {
		t.Fatal("registered after close")
	}
}

// TestOutboxProducerCorrelation follows a committed intent across a detached relay.
func TestOutboxProducerCorrelation(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	instrumentation, err := New(Options{TracerProvider: tp, Queues: []string{"default"}})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "trace.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	protector, err := payload.New(payload.Options{ActiveKeyID: "a", Keys: map[string][]byte{"a": make([]byte, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	store, err := outbox.New(db, database.SQLite, "trace", protector)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	a, err := app.New(&app.Options{Logger: slog.Default(), Database: db, DatabaseDialect: database.SQLite, Queue: memory.New(), Outbox: store, Instrumentation: instrumentation})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	if err := a.RegisterJob(tracedJob{provider: tp, handled: make(chan struct{})}); err != nil {
		t.Fatal(err)
	}
	producer, span := tp.Tracer("test").Start(t.Context(), "original-request")
	if err := database.WithTx(producer, db, nil, func(ctx context.Context, tx database.DBTX) error {
		_, err := a.DispatchTx(ctx, tx, "integration", nil, job.DispatchConfig{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	span.End()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := a.RelayOutbox(ctx, outbox.RelayOptions{Observer: func(_ context.Context, n outbox.Notification) {
		if n.Phase == "sent" {
			cancel()
		}
	}}); err != nil {
		t.Fatal(err)
	}
	var record, publish tracetest.SpanStub
	for _, s := range exporter.GetSpans() {
		if s.Name == "outbox record" {
			record = s
		}
		if s.Name == "outbox publish" {
			publish = s
		}
	}
	if !publish.SpanContext.IsValid() || publish.Parent.SpanID() != record.SpanContext.SpanID() {
		t.Fatal("relay lost original recording correlation")
	}
}
