package otel

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/observe"
	"github.com/go-hypercube/go-hypercube/queue"
	"github.com/go-hypercube/go-hypercube/ratelimiter"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// matches isolates custom error matching panics on observational paths.
func matches(err, target error) (matched bool) {
	defer func() { _ = recover() }()
	return errors.Is(err, target)
}

// result classifies errors without formatting potentially confidential messages.
func result(err error) observe.Result {
	if err == nil {
		return observe.Result{Outcome: "success"}
	}
	return observe.Result{Outcome: "error", ErrorClass: observe.Classify(err)}
}

// begin starts a guarded framework scope and supplies a terminal classifier.
func (i *Instrumentation) begin(ctx context.Context, component, name string) (context.Context, func(error)) {
	ctx, s := observe.Start(ctx, i, observe.Operation{Component: component, Name: name, Kind: "client"})
	return ctx, func(err error) {
		r := result(err)
		if component == "sql" && err == driver.ErrSkip {
			r = observe.Result{Outcome: observe.OutcomeSkipped}
		}
		s.End(r)
	}
}

// Cache wraps portable operations while preserving required atomic locking.
func (i *Instrumentation) Cache(next cache.Cache) cache.Cache {
	return &lockingCache{cacheWrapper: &cacheWrapper{Cache: next, owner: i}, locker: next}
}

// cacheWrapper delegates cache operations without capturing keys or values.
type cacheWrapper struct {
	// Cache remains caller-owned.
	cache.Cache
	// owner supplies selected operation telemetry.
	owner *Instrumentation
}

// Get records lookup hit or miss without exposing key material.
func (c *cacheWrapper) Get(ctx context.Context, key string) (string, error) {
	ctx, s := observe.Start(ctx, c.owner, observe.Operation{Component: "cache", Name: "get", Kind: "client"})
	v, err := c.Cache.Get(ctx, key)
	r := result(err)
	if matches(err, cache.ErrNotFound) {
		r = observe.Result{Outcome: "miss"}
	} else if err == nil {
		r.Outcome = "hit"
	}
	s.End(r)
	return v, err
}

// Has records presence without retaining the key.
func (c *cacheWrapper) Has(ctx context.Context, key string) (bool, error) {
	ctx, s := observe.Start(ctx, c.owner, observe.Operation{Component: "cache", Name: "has", Kind: "client"})
	v, err := c.Cache.Has(ctx, key)
	r := result(err)
	if err == nil {
		r.Outcome = "miss"
		if v {
			r.Outcome = "hit"
		}
	}
	s.End(r)
	return v, err
}

// Set delegates storage once.
func (c *cacheWrapper) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	ctx, end := c.owner.begin(ctx, "cache", "set")
	err := c.Cache.Set(ctx, key, value, ttl)
	end(err)
	return err
}

// Delete delegates removal once.
func (c *cacheWrapper) Delete(ctx context.Context, key string) error {
	ctx, end := c.owner.begin(ctx, "cache", "delete")
	err := c.Cache.Delete(ctx, key)
	end(err)
	return err
}

// Increment delegates arithmetic once.
func (c *cacheWrapper) Increment(ctx context.Context, key string, delta int64) (int64, error) {
	ctx, end := c.owner.begin(ctx, "cache", "increment")
	v, err := c.Cache.Increment(ctx, key, delta)
	end(err)
	return v, err
}

// Expire delegates expiry once.
func (c *cacheWrapper) Expire(ctx context.Context, key string, ttl time.Duration) error {
	ctx, end := c.owner.begin(ctx, "cache", "expire")
	err := c.Cache.Expire(ctx, key, ttl)
	end(err)
	return err
}

// lockingCache preserves the underlying backend locking capability.
type lockingCache struct {
	// cacheWrapper supplies ordinary cache operations.
	*cacheWrapper
	// locker supplies atomic ownership.
	locker cache.Locker
}

// Lock preserves the backend lock handle's ownership contract.
func (c *lockingCache) Lock(ctx context.Context, key string, ttl time.Duration) (cache.Lock, error) {
	ctx, end := c.owner.begin(ctx, "cache", "lock")
	lock, err := c.locker.Lock(ctx, key, ttl)
	end(err)
	if err != nil {
		return lock, err
	}
	return &lockWrapper{Lock: lock, owner: c.owner}, nil
}

// lockWrapper instruments explicit operations without adding renewal workers.
type lockWrapper struct {
	// Lock is the caller-owned acquired handle.
	cache.Lock
	// owner supplies operation scopes.
	owner *Instrumentation
}

// Renew delegates ownership renewal.
func (l *lockWrapper) Renew(ctx context.Context, ttl time.Duration) error {
	ctx, end := l.owner.begin(ctx, "cache", "lock.renew")
	err := l.Lock.Renew(ctx, ttl)
	end(err)
	return err
}

// Release delegates ownership release.
func (l *lockWrapper) Release(ctx context.Context) error {
	ctx, end := l.owner.begin(ctx, "cache", "lock.release")
	err := l.Lock.Release(ctx)
	end(err)
	return err
}

// Limiter wraps admission without recording identity keys or changing quota decisions.
func (i *Instrumentation) Limiter(next ratelimiter.Limiter) ratelimiter.Limiter {
	return ratelimiter.Func(func(ctx context.Context, key string, cost int64) (ratelimiter.Result, error) {
		ctx, s := observe.Start(ctx, i, observe.Operation{Component: "ratelimiter", Name: "allow", Kind: "client"})
		v, err := next.Allow(ctx, key, cost)
		r := result(err)
		if err == nil {
			r.Outcome = "rejected"
			if v.Allowed {
				r.Outcome = "allowed"
			}
		}
		s.End(r)
		return v, err
	})
}

// Transport wraps outbound HTTP without recording URLs, headers or body content.
func (i *Instrumentation) Transport(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}
	return &transport{next: next, owner: i}
}

// transport borrows an HTTP transport without acquiring connection ownership.
type transport struct {
	// next executes the request once.
	next http.RoundTripper
	// owner supplies propagation and operation scopes.
	owner *Instrumentation
}

// RoundTrip clones headers before injecting trace context and leaves streams caller-owned.
func (t *transport) RoundTrip(request *http.Request) (*http.Response, error) {
	if event.Suppressed(request.Context()) {
		return t.next.RoundTrip(request)
	}
	ctx, s := observe.Start(request.Context(), t.owner, observe.Operation{Component: "http", Name: "request", Kind: "client", Method: request.Method})
	r := request.Clone(ctx)
	if r.Header == nil {
		r.Header = make(http.Header)
	}
	carrier := map[string]string{}
	observe.Inject(ctx, t.owner, carrier)
	for k, v := range carrier {
		r.Header.Set(k, v)
	}
	response, err := t.next.RoundTrip(r)
	outcome := result(err)
	if response != nil {
		outcome.Status = response.StatusCode
		if response.StatusCode >= 400 {
			outcome.Outcome = "error"
			outcome.ErrorClass = "http.server_error"
		}
	}
	if err != nil || response == nil || response.Body == nil {
		s.End(outcome)
	} else {
		original := response.Body
		wrapped := &body{ReadCloser: original, finish: func(err error) {
			if err != nil {
				outcome = result(err)
			}
			s.End(outcome)
		}}
		if writer, ok := original.(io.Writer); ok {
			response.Body = &writeBody{body: wrapped, writer: writer}
		} else {
			response.Body = wrapped
		}
	}
	return response, err
}

// body ends an HTTP client scope at EOF or Close without consuming extra bytes.
type body struct {
	// ReadCloser is the response stream owned by the caller.
	io.ReadCloser
	// finish records a terminal stream result.
	finish func(error)
	// once prevents duplicate completion.
	once sync.Once
}

// Read delegates reads and observes terminal errors.
func (b *body) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		cause := err
		if err == io.EOF {
			cause = nil
		}
		b.once.Do(func() { b.finish(cause) })
	}
	return n, err
}

// Close preserves stream cleanup ownership.
func (b *body) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.finish(err) })
	return err
}

// guardedStats isolates backend panics from the SDK's collection worker.
func guardedStats(ctx context.Context, provider queue.StatsProvider, name string) (snapshot queue.QueueStats, err error) {
	defer func() {
		if recover() != nil {
			snapshot = queue.QueueStats{}
			err = ErrInvalidOptions
		}
	}()
	return provider.Stats(ctx, name)
}

// ObserveQueues registers bounded point-in-time observations for configured queues.
func (i *Instrumentation) ObserveQueues(provider queue.StatsProvider, names []string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed || provider == nil {
		return ErrInvalidOptions
	}
	names = append([]string(nil), names...)
	for _, name := range names {
		if !i.queues[name] {
			return ErrInvalidOptions
		}
	}
	gauge, err := i.meter.Int64ObservableGauge("hypercube.queue.messages", metric.WithUnit("{message}"))
	if err != nil {
		return err
	}
	registration, err := i.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(event.Suppress(ctx), 2*time.Second)
		defer cancel()
		for _, name := range names {
			if ctx.Err() != nil {
				break
			}
			stats, err := guardedStats(ctx, provider, name)
			if err != nil {
				continue
			}
			for state, value := range map[string]int64{"ready": stats.Ready, "delayed": stats.Delayed, "in_flight": stats.InFlight, "dead": stats.Dead} {
				o.ObserveInt64(gauge, value, metric.WithAttributes(attribute.String("queue", name), attribute.String("state", state)))
			}
		}
		return nil
	}, gauge)
	if err == nil {
		i.registrations = append(i.registrations, registration)
	}
	return err
}

// writeBody preserves bidirectional response streams used by successful HTTP upgrades.
type writeBody struct {
	// body observes stream completion and delegates reads and closes.
	*body
	// writer is the underlying writable upgrade stream.
	writer io.Writer
}

// Write preserves upgrade writes without buffering or duplicating them.
func (b *writeBody) Write(p []byte) (int, error) {
	n, err := b.writer.Write(p)
	if err != nil {
		b.once.Do(func() { b.finish(err) })
	}
	return n, err
}
