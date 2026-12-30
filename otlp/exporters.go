package otlp

import (
	"context"

	"github.com/go-hypercube/go-hypercube/event"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// traceExporter suppresses recursive observation of owned exporter transport work.
type traceExporter struct {
	// SpanExporter is the SDK-owned exporter being delegated to.
	sdktrace.SpanExporter
}

// ExportSpans excludes exporter HTTP calls from framework observation.
func (e traceExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	return e.SpanExporter.ExportSpans(event.Suppress(ctx), spans)
}

// Shutdown suppresses exporter cleanup while preserving its deadline.
func (e traceExporter) Shutdown(ctx context.Context) error {
	return e.SpanExporter.Shutdown(event.Suppress(ctx))
}

// metricExporter suppresses recursive observation of owned metric export work.
type metricExporter struct {
	// Exporter supplies aggregation and temporality selection as well as transport.
	sdkmetric.Exporter
}

// Export excludes exporter HTTP calls from framework observation.
func (e metricExporter) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	return e.Exporter.Export(event.Suppress(ctx), data)
}

// ForceFlush suppresses any transport work during a flush.
func (e metricExporter) ForceFlush(ctx context.Context) error {
	return e.Exporter.ForceFlush(event.Suppress(ctx))
}

// Shutdown suppresses exporter cleanup while preserving its deadline.
func (e metricExporter) Shutdown(ctx context.Context) error {
	return e.Exporter.Shutdown(event.Suppress(ctx))
}
