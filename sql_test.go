package otel

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// preparedDriver supplies only the mandatory legacy driver interfaces.
type preparedDriver struct{}

// Open returns a prepared-only connection.
func (preparedDriver) Open(string) (driver.Conn, error) { return preparedConn{}, nil }

// preparedConn intentionally omits optional fast-path and transaction option interfaces.
type preparedConn struct{}

// Prepare returns a legacy statement.
func (preparedConn) Prepare(string) (driver.Stmt, error) { return preparedStmt{}, nil }

// Close releases the test connection.
func (preparedConn) Close() error { return nil }

// Begin returns a legacy transaction.
func (preparedConn) Begin() (driver.Tx, error) { return preparedTx{}, nil }

// preparedStmt verifies database/sql fallback to ordinary prepared statements.
type preparedStmt struct{}

// Close releases the test statement.
func (preparedStmt) Close() error { return nil }

// NumInput declares one argument.
func (preparedStmt) NumInput() int { return 1 }

// Exec returns a detached successful result.
func (preparedStmt) Exec([]driver.Value) (driver.Result, error) { return driver.RowsAffected(1), nil }

// Query supplies deterministic rows.
func (preparedStmt) Query([]driver.Value) (driver.Rows, error) { return &preparedRows{}, nil }

// preparedRows returns one row then EOF.
type preparedRows struct {
	// read marks the single row consumed.
	read bool
}

// Columns identifies the result column.
func (*preparedRows) Columns() []string { return []string{"value"} }

// Close releases the row stream.
func (*preparedRows) Close() error { return nil }

// Next supplies the original driver value without extra reads.
func (r *preparedRows) Next(values []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read = true
	values[0] = int64(7)
	return nil
}

// preparedTx supports only legacy transaction completion.
type preparedTx struct{}

// Commit confirms the test transaction.
func (preparedTx) Commit() error { return nil }

// Rollback confirms rollback.
func (preparedTx) Rollback() error { return nil }

// preparedConnector exercises connector wrapping independently of DriverContext.
type preparedConnector struct{}

// Connect supplies a legacy connection through a configured connector.
func (preparedConnector) Connect(context.Context) (driver.Conn, error) { return preparedConn{}, nil }

// Driver returns the legacy driver.
func (preparedConnector) Driver() driver.Driver { return preparedDriver{} }

// TestSQLConnectorAndPreparedFallback checks connector construction, execution and query fallback.
func TestSQLConnectorAndPreparedFallback(t *testing.T) {
	i, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(i.Connector(preparedConnector{}))
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(context.Background(), "private SQL", 7); err != nil {
		t.Fatal(err)
	}
	var value int
	if err := db.QueryRowContext(context.Background(), "private query", 7).Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != 7 {
		t.Fatalf("value=%d", value)
	}
	for _, options := range []*sql.TxOptions{{ReadOnly: true}, {Isolation: sql.LevelSerializable}} {
		if tx, err := db.BeginTx(context.Background(), options); err == nil {
			_ = tx.Rollback()
			t.Fatal("unsupported transaction options accepted")
		}
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// TestSQLDriverContextFallback verifies legacy driver wrapping exposes a usable connector.
func TestSQLDriverContextFallback(t *testing.T) {
	i, _ := New(Options{})
	wrapped := i.Driver(preparedDriver{})
	connector, err := wrapped.(driver.DriverContext).OpenConnector("private dsn")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := db.PingContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// TestSQLPreservesCancellationCleanupCapabilities prevents unsafe canceled-transaction reuse.
func TestSQLPreservesCancellationCleanupCapabilities(t *testing.T) {
	i, _ := New(Options{})
	conn, err := i.Connector(preparedConnector{}).Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, ok := conn.(driver.SessionResetter); ok {
		t.Fatal("invented session reset capability")
	}
	if _, ok := conn.(driver.Validator); ok {
		t.Fatal("invented validation capability")
	}
}

// skippingConn supports a fast path that asks database/sql to prepare instead.
type skippingConn struct{ preparedConn }

// ExecContext preserves the standard fallback sentinel.
func (skippingConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, driver.ErrSkip
}

// TestSQLFallbackIsSkippedRatherThanFailed prevents false error telemetry on valid fallback paths.
func TestSQLFallbackIsSkippedRatherThanFailed(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	i, _ := New(Options{TracerProvider: provider})
	conn := wrapSQLConn(skippingConn{}, i)
	_, err := conn.(driver.ExecerContext).ExecContext(context.Background(), "private SQL", nil)
	if err != driver.ErrSkip {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 || !hasAttribute(spans[0].Attributes, "hypercube.outcome", "skipped") {
		t.Fatal("fallback recorded as a failure")
	}
}
