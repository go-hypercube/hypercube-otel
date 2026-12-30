// Package otlp constructs explicitly owned OpenTelemetry SDK resources.
package otlp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	hyperotel "github.com/go-hypercube/hypercube-otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Config configures SDK resources owned exclusively by the returned runtime.
type Config struct {
	// Operations permits configured job and service operation names.
	Operations []string
	// Queues permits configured queue names in metric dimensions.
	Queues []string
	// Namespaces permits configured namespaces in metric dimensions.
	Namespaces []string
	// ServiceName identifies this application and is required.
	ServiceName string
	// ServiceVersion identifies the deployed application revision.
	ServiceVersion string
	// Sampler defaults to parent-based sampling of every root span.
	Sampler sdktrace.Sampler
	// TraceOptions configure the official OTLP/HTTP trace exporter.
	TraceOptions []otlptracehttp.Option
	// MetricOptions configure the official OTLP/HTTP metric exporter.
	MetricOptions []otlpmetrichttp.Option
	// ExportInterval defaults to sixty seconds.
	ExportInterval time.Duration
	// ShutdownTimeout caps flush and shutdown operations; zero selects five seconds.
	ShutdownTimeout time.Duration
}

// Runtime owns its providers and exporters. Drain application users before Shutdown.
type Runtime struct {
	// once serializes and memoizes shutdown.
	once sync.Once
	// shutdownErr is the terminal cleanup result.
	shutdownErr error
	// Instrumentation supplies the framework observer and opt-in wrappers.
	*hyperotel.Instrumentation
	// traces owns the trace processor and exporter.
	traces *sdktrace.TracerProvider
	// metrics owns the metric reader and exporter.
	metrics *sdkmetric.MeterProvider
	// timeout bounds cleanup independently of application work.
	timeout time.Duration
}

// New builds OTLP/HTTP providers without changing process-global providers.
func New(ctx context.Context, c Config) (*Runtime, error) {
	if c.ServiceName == "" || c.ExportInterval < 0 || c.ShutdownTimeout < 0 {
		return nil, fmt.Errorf("%w: service name or timeout", hyperotel.ErrInvalidOptions)
	}
	if c.ExportInterval == 0 {
		c.ExportInterval = time.Minute
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 5 * time.Second
	}
	if c.Sampler == nil {
		c.Sampler = sdktrace.ParentBased(sdktrace.AlwaysSample())
	}
	initCtx, cancel := context.WithTimeout(ctx, c.ShutdownTimeout)
	defer cancel()
	traces, err := otlptracehttp.New(initCtx, c.TraceOptions...)
	if err != nil {
		return nil, fmt.Errorf("create trace exporter: %w", err)
	}
	metrics, err := otlpmetrichttp.New(initCtx, c.MetricOptions...)
	if err != nil {
		cleanup, done := context.WithTimeout(context.Background(), c.ShutdownTimeout)
		defer done()
		return nil, errors.Join(fmt.Errorf("create metric exporter: %w", err), traces.Shutdown(cleanup))
	}
	res := resource.NewSchemaless(attribute.String("service.name", c.ServiceName), attribute.String("service.version", c.ServiceVersion))
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithSampler(c.Sampler), sdktrace.WithBatcher(traceExporter{SpanExporter: traces}, sdktrace.WithMaxQueueSize(2048), sdktrace.WithExportTimeout(5*time.Second)))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithCardinalityLimit(2000), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter{Exporter: metrics}, sdkmetric.WithInterval(c.ExportInterval), sdkmetric.WithTimeout(5*time.Second))))
	inst, err := hyperotel.New(hyperotel.Options{TracerProvider: tp, MeterProvider: mp, Queues: c.Queues, Namespaces: c.Namespaces, Operations: c.Operations})
	r := &Runtime{Instrumentation: inst, traces: tp, metrics: mp, timeout: c.ShutdownTimeout}
	if err != nil {
		return nil, errors.Join(err, r.Shutdown(context.Background()))
	}
	return r, nil
}

// ForceFlush exports pending data within the caller deadline and configured budget.
func (r *Runtime) ForceFlush(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	return errors.Join(r.traces.ForceFlush(ctx), r.metrics.ForceFlush(ctx))
}

// Shutdown releases registrations and owned providers under one shared deadline.
func (r *Runtime) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	r.once.Do(func() {
		var registrationErr error
		if r.Instrumentation != nil {
			registrationErr = r.Close(ctx)
		}
		r.shutdownErr = errors.Join(registrationErr, r.traces.Shutdown(ctx), r.metrics.Shutdown(ctx))
	})
	return r.shutdownErr
}
