package otel

import (
	"context"
	"time"

	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/outbox"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// OutboxStatsProvider supplies bounded, metadata-only backlog snapshots.
type OutboxStatsProvider interface {
	// Stats returns retained state counts and oldest unsent creation time.
	Stats(context.Context) (outbox.Stats, error)
}

// outboxStats isolates provider panics from telemetry collection.
func outboxStats(ctx context.Context, p OutboxStatsProvider) (result outbox.Stats, err error) {
	defer func() {
		if recover() != nil {
			result = outbox.Stats{}
			err = ErrInvalidOptions
		}
	}()
	return p.Stats(ctx)
}

// ObserveOutbox registers one explicitly named store; Close unregisters its callback.
// name must be included in Options.Operations to bound the resource dimension.
func (i *Instrumentation) ObserveOutbox(name string, p OutboxStatsProvider) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed || p == nil || !i.operations[name] {
		return ErrInvalidOptions
	}
	messages, err := i.meter.Int64ObservableGauge("hypercube.outbox.messages", metric.WithUnit("{message}"))
	if err != nil {
		return err
	}
	age, err := i.meter.Float64ObservableGauge("hypercube.outbox.oldest_unsent_age", metric.WithUnit("s"))
	if err != nil {
		return err
	}
	registration, err := i.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(event.Suppress(ctx), 2*time.Second)
		defer cancel()
		stats, err := outboxStats(ctx, p)
		if err != nil {
			return ErrInvalidOptions
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for state, count := range map[string]int64{"pending": stats.Pending, "leased": stats.Leased, "blocked": stats.Blocked, "sent": stats.Sent} {
			o.ObserveInt64(messages, count, metric.WithAttributes(attribute.String("outbox", name), attribute.String("state", state)))
		}
		seconds := 0.0
		if !stats.OldestPending.IsZero() {
			seconds = max(0, time.Since(stats.OldestPending).Seconds())
		}
		o.ObserveFloat64(age, seconds, metric.WithAttributes(attribute.String("outbox", name)))
		return nil
	}, messages, age)
	if err == nil {
		i.registrations = append(i.registrations, registration)
	}
	return err
}
