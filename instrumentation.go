// Package otel adapts framework observation hooks to OpenTelemetry without globals.
package otel

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// ErrInvalidOptions identifies invalid telemetry configuration.
var ErrInvalidOptions = errors.New("otel: invalid options")

// Options supplies caller-owned providers; omitted providers are no-ops.
type Options struct {
	// Operations permits finite configured operation names, such as registered jobs.
	Operations []string
	// TracerProvider creates spans and remains caller-owned.
	TracerProvider trace.TracerProvider
	// MeterProvider creates instruments and remains caller-owned.
	MeterProvider metric.MeterProvider
	// Propagator defaults to W3C TraceContext without baggage.
	Propagator propagation.TextMapPropagator
	// Queues is the finite set of queue names permitted as metric attributes.
	Queues []string
	// Namespaces is the finite set of job/plugin namespaces permitted as attributes.
	Namespaces []string
}

// Instrumentation records selected metadata and owns only its metric callbacks.
type Instrumentation struct {
	// tracer starts execution spans.
	tracer trace.Tracer
	// meter registers optional callback instruments.
	meter metric.Meter
	// propagator transports W3C correlation metadata.
	propagator propagation.TextMapPropagator
	// duration measures all framework operation durations in seconds.
	duration metric.Float64Histogram
	// count measures terminal outcomes.
	count metric.Int64Counter
	// stages measures lifecycle transitions such as confirmed retries.
	stages metric.Int64Counter
	// stageDuration measures completed sub-operation latency in seconds.
	stageDuration metric.Float64Histogram
	// httpDuration follows the stable HTTP server duration convention.
	httpDuration metric.Float64Histogram
	// active counts currently executing HTTP requests.
	active metric.Int64UpDownCounter
	// queues and namespaces bound configured dimensions.
	queues, namespaces map[string]bool
	// operations bounds job names and other potentially externally supplied names.
	operations map[string]bool
	// mu protects callback ownership and closed state.
	mu sync.Mutex
	// registrations are released without closing caller providers.
	registrations []metric.Registration
	// closed rejects new registrations.
	closed bool
}

// New creates instruments without starting exporters or background work.
func New(o Options) (*Instrumentation, error) {
	if o.TracerProvider == nil {
		o.TracerProvider = tracenoop.NewTracerProvider()
	}
	if o.MeterProvider == nil {
		o.MeterProvider = metricnoop.NewMeterProvider()
	}
	if o.Propagator == nil {
		o.Propagator = propagation.TraceContext{}
	}
	i := &Instrumentation{tracer: o.TracerProvider.Tracer("github.com/go-hypercube/hypercube-otel"), meter: o.MeterProvider.Meter("github.com/go-hypercube/hypercube-otel"), propagator: o.Propagator, queues: allowlist(o.Queues), namespaces: allowlist(o.Namespaces), operations: operationNames(o.Operations)}
	var err error
	i.duration, err = i.meter.Float64Histogram("hypercube.operation.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	i.count, err = i.meter.Int64Counter("hypercube.operation.count")
	if err != nil {
		return nil, err
	}
	i.stages, err = i.meter.Int64Counter("hypercube.operation.stages")
	if err != nil {
		return nil, err
	}
	i.stageDuration, err = i.meter.Float64Histogram("hypercube.operation.stage.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	i.httpDuration, err = i.meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	i.active, err = i.meter.Int64UpDownCounter("http.server.active_requests", metric.WithUnit("{request}"))
	if err != nil {
		return nil, err
	}
	return i, nil
}

// allowlist copies configured resource names into an immutable set.
func allowlist(names []string) map[string]bool {
	out := make(map[string]bool, len(names))
	for _, name := range names {
		out[name] = true
	}
	return out
}

// operationNames defines the finite operation vocabulary, extended by explicit configuration.
func operationNames(configured []string) map[string]bool {
	names := allowlist([]string{"record", "relay", "request", "dispatch", "run", "worker", "setup", "boot", "start", "shutdown", "close", "register", "install", "render", "up", "down", "migrate", "seed", "get", "set", "delete", "has", "increment", "expire", "lock", "lock.renew", "lock.release", "allow", "exec", "query", "rows", "transaction", "put", "open", "stat", "list", "copy", "signget", "signput", "beginmultipart", "signpart", "listparts", "completemultipart", "abortmultipart", "send", "prepare", "enqueue", "deliver", "publish", "subscribe", "unsubscribe", "receive", "process", "connect", "disconnect", "health", "policy", "gateway.health", "gateway.check", "sse.deliver", "websocket.deliver", "websocket.authorize", "websocket.handle"})
	for _, name := range []string{"AssignRole", "AuthenticateSession", "AuthenticateToken", "BeginIdentifierChange", "BeginMFAEnrollment", "BeginNative", "BeginOAuth", "BeginPasswordReset", "BeginRegistration", "Can", "CanAll", "CanAny", "CaptureOAuth", "ChangePassword", "CheckRecent", "Cleanup", "CompleteIdentifierChange", "CompleteMFA", "CompleteNative", "CompleteOAuth", "CompleteRegistration", "ConfirmMFAEnrollment", "ConfirmPassword", "CreatePermission", "CreateRole", "DeletePermission", "DeleteRole", "DisableMFA", "DisableUser", "ExternalAccounts", "GrantPermission", "GrantRolePermission", "HasAllRoles", "HasAnyRole", "HasRole", "Identifiers", "Inspect", "IsSuperAdmin", "Login", "Logout", "LogoutEverywhere", "Permission", "Permissions", "Queue", "Refresh", "RegenerateRecoveryCodes", "RemoveIdentifier", "RemoveRole", "Render", "Require", "RequireAll", "RequireAny", "RequireVerified", "ResetCache", "ResetPassword", "RevokePermission", "RevokeRolePermission", "RevokeSession", "Role", "RolePermissions", "Roles", "Send", "SendNow", "SessionData", "Sessions", "SyncPermissions", "SyncRolePermissions", "SyncRoles", "Unlink", "UpdatePermission", "UpdateRole", "User"} {
		names[name] = true
	}
	for _, name := range configured {
		names[name] = true
	}
	return names
}

// resourceName maps unconfigured resource names to a fixed label.
func resourceName(names map[string]bool, name string) string {
	if names[name] {
		return name
	}
	return "other"
}

// Start installs a span in the returned execution context.
func (i *Instrumentation) Start(ctx context.Context, op observe.Operation) (context.Context, observe.Scope) {
	op.Name = resourceName(i.operations, op.Name)
	kind := trace.SpanKindInternal
	switch op.Kind {
	case "server":
		kind = trace.SpanKindServer
	case "client":
		kind = trace.SpanKindClient
	case "producer":
		kind = trace.SpanKindProducer
	case "consumer":
		kind = trace.SpanKindConsumer
	}
	attrs := []attribute.KeyValue{attribute.String("hypercube.component", op.Component), attribute.String("hypercube.operation", op.Name), attribute.String("hypercube.operation.kind", op.Kind)}
	if op.Queue != "" {
		attrs = append(attrs, attribute.String("messaging.destination.name", resourceName(i.queues, op.Queue)))
	}
	if op.Namespace != "" {
		attrs = append(attrs, attribute.String("hypercube.namespace", resourceName(i.namespaces, op.Namespace)))
	}
	if op.Method != "" {
		attrs = append(attrs, attribute.String("http.request.method", method(op.Method)))
	}
	opts := []trace.SpanStartOption{trace.WithSpanKind(kind), trace.WithAttributes(attrs...)}
	if op.Component == "broadcast" && kind == trace.SpanKindConsumer {
		if remote := trace.SpanContextFromContext(ctx); remote.IsValid() {
			opts = append(opts, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote}))
		}
	}
	if kind == trace.SpanKindConsumer {
		if ambient, ok := ctx.Value(ambientKey{}).(trace.SpanContext); ok && ambient.IsValid() {
			opts = append(opts, trace.WithLinks(trace.Link{SpanContext: ambient}))
		}
	}
	ctx, span := i.tracer.Start(ctx, op.Component+" "+op.Name, opts...)
	s := &scope{owner: i, span: span, started: time.Now(), attributes: attrs, http: op.Kind == "server", route: op.Route}
	if s.http {
		i.active.Add(ctx, 1, metric.WithAttributes(attribute.String("http.request.method", method(op.Method))))
	}
	s.ctx = ctx
	s.method = method(op.Method)
	return ctx, s
}

// method normalizes user-supplied HTTP methods to a finite vocabulary.
func method(value string) string {
	switch value {
	case "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "CONNECT", "TRACE":
		return value
	}
	return "_OTHER"
}

// Inject copies only W3C trace fields; baggage and custom propagation fields are omitted.
func (i *Instrumentation) Inject(ctx context.Context, carrier map[string]string) {
	temp := propagation.MapCarrier{}
	i.propagator.Inject(ctx, temp)
	if len(temp["traceparent"])+len(temp["tracestate"]) > 4096 {
		return
	}
	for _, key := range []string{"traceparent", "tracestate"} {
		if value := temp[key]; value != "" {
			carrier[key] = value
		}
	}
}

// ambientKey preserves a local processing context as a span link.
type ambientKey struct{}

// Extract ignores baggage and bounds all remotely supplied propagation metadata.
func (i *Instrumentation) Extract(ctx context.Context, carrier map[string]string) context.Context {
	clean := propagation.MapCarrier{}
	total := 0
	for _, key := range []string{"traceparent", "tracestate"} {
		value := carrier[key]
		total += len(value)
		clean[key] = value
	}
	if total > 4096 {
		return ctx
	}
	ambient := trace.SpanContextFromContext(ctx)
	extracted := i.propagator.Extract(ctx, clean)
	return context.WithValue(extracted, ambientKey{}, ambient)
}

// Close unregisters owned callbacks and never closes supplied providers.
func (i *Instrumentation) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.closed = true
	var errs []error
	for _, r := range i.registrations {
		errs = append(errs, r.Unregister())
	}
	i.registrations = nil
	return errors.Join(errs...)
}

// scope owns one span and its terminal measurements.
type scope struct {
	// owner supplies the immutable instrument set.
	owner *Instrumentation
	// span is ended exactly once.
	span trace.Span
	// ctx carries trace correlation for metric exemplars.
	ctx context.Context
	// started is a monotonic duration origin.
	started time.Time
	// attributes contains selected scalar dimensions.
	attributes []attribute.KeyValue
	// http selects server-specific instruments.
	http bool
	// route is the registered route template.
	route string
	// method is the normalized HTTP method.
	method string
	// once rejects repeated terminal notifications.
	once sync.Once
}

// Event records a fixed lifecycle stage without retaining free-form diagnostic data.
func (s *scope) Event(stage observe.Stage) {
	attrs := append([]attribute.KeyValue{}, s.attributes...)
	attrs = append(attrs, attribute.String("hypercube.stage", stage.Name), attribute.String("hypercube.outcome", stage.Outcome))
	s.owner.stages.Add(s.ctx, 1, metric.WithAttributes(attrs...))
	if stage.Duration > 0 {
		s.owner.stageDuration.Record(s.ctx, stage.Duration.Seconds(), metric.WithAttributes(attrs...))
	}
	s.span.AddEvent(stage.Name, trace.WithAttributes(attribute.String("hypercube.outcome", stage.Outcome)))
}

// End records latency and the classified outcome exactly once.
func (s *scope) End(result observe.Result) {
	s.once.Do(func() {
		elapsed := time.Since(s.started).Seconds()
		attrs := append([]attribute.KeyValue{}, s.attributes...)
		attrs = append(attrs, attribute.String("hypercube.outcome", result.Outcome))
		if result.Outcome == "error" {
			s.span.SetStatus(codes.Error, "operation failed")
		}
		if result.ErrorClass != "" && result.Outcome == "error" {
			attrs = append(attrs, attribute.String("error.type", result.ErrorClass))
			s.span.SetStatus(codes.Error, "operation failed")
		}
		if result.Queue != "" {
			attrs = append(attrs, attribute.String("messaging.destination.name", resourceName(s.owner.queues, result.Queue)))
		}
		route := result.Route
		if route == "" {
			route = s.route
		}
		if route != "" {
			attrs = append(attrs, attribute.String("http.route", route))
			s.span.SetName(s.method + " " + route)
		}
		if result.Status >= 100 && result.Status <= 599 {
			attrs = append(attrs, attribute.Int("http.response.status_code", result.Status))
		}
		s.span.SetAttributes(attrs...)
		s.owner.duration.Record(s.ctx, elapsed, metric.WithAttributes(attrs...))
		s.owner.count.Add(s.ctx, 1, metric.WithAttributes(attrs...))
		if s.http {
			s.owner.httpDuration.Record(s.ctx, elapsed, metric.WithAttributes(attrs...))
			s.owner.active.Add(s.ctx, -1, metric.WithAttributes(attribute.String("http.request.method", s.method)))
		}
		s.span.End()
	})
}

var _ observe.Instrumentation = (*Instrumentation)(nil)
