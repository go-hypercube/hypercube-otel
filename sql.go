package otel

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"

	"github.com/go-hypercube/go-hypercube/observe"
)

// Driver decorates SQL context operations before registration without capturing SQL.
func (i *Instrumentation) Driver(next driver.Driver) driver.Driver {
	return &sqlDriver{next: next, owner: i}
}

// Connector decorates a configured connector before sql.OpenDB without owning it.
func (i *Instrumentation) Connector(next driver.Connector) driver.Connector {
	return &sqlConnector{next: next, owner: i}
}

// sqlDriver preserves legacy opening and context-aware connectors.
type sqlDriver struct {
	// next is the caller-owned driver.
	next driver.Driver
	// owner supplies safe telemetry scopes.
	owner *Instrumentation
}

// Open preserves legacy connection acquisition.
func (d *sqlDriver) Open(name string) (driver.Conn, error) {
	c, err := d.next.Open(name)
	if err != nil {
		return nil, err
	}
	return wrapSQLConn(c, d.owner), nil
}

// OpenConnector delegates DriverContext when supported and otherwise retains the DSN.
func (d *sqlDriver) OpenConnector(name string) (driver.Connector, error) {
	if next, ok := d.next.(driver.DriverContext); ok {
		c, err := next.OpenConnector(name)
		if err != nil {
			return nil, err
		}
		return d.owner.Connector(c), nil
	}
	return &legacyConnector{driver: d, name: name}, nil
}

// legacyConnector adapts drivers without context-aware connection acquisition.
type legacyConnector struct {
	// driver supplies the original legacy behavior.
	driver *sqlDriver
	// name is private connection configuration, never exported.
	name string
}

// Driver returns the instrumented driver.
func (c *legacyConnector) Driver() driver.Driver { return c.driver }

// Connect checks cancellation before invoking a legacy driver.
func (c *legacyConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.driver.Open(c.name)
}

// sqlConnector preserves configured connection ownership.
type sqlConnector struct {
	// next opens original connections.
	next driver.Connector
	// owner supplies operation scopes.
	owner *Instrumentation
}

// Driver returns the decorated underlying driver.
func (c *sqlConnector) Driver() driver.Driver { return c.owner.Driver(c.next.Driver()) }

// Connect wraps exactly one connection without reopening it.
func (c *sqlConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.next.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return wrapSQLConn(conn, c.owner), nil
}

// wrapSQLConn preserves reset and validation capabilities used for cancellation cleanup.
func wrapSQLConn(next driver.Conn, owner *Instrumentation) driver.Conn {
	base := &sqlConn{Conn: next, owner: owner}
	reset, hasReset := next.(driver.SessionResetter)
	validate, hasValidate := next.(driver.Validator)
	if hasReset && hasValidate {
		return struct {
			*sqlConn
			driver.SessionResetter
			driver.Validator
		}{base, reset, validate}
	}
	if hasReset {
		return struct {
			*sqlConn
			driver.SessionResetter
		}{base, reset}
	}
	if hasValidate {
		return struct {
			*sqlConn
			driver.Validator
		}{base, validate}
	}
	return base
}

// sqlConn delegates mandatory connection methods and optional capability fallbacks.
type sqlConn struct {
	// Conn remains owned by database/sql.
	driver.Conn
	// owner supplies selected operation telemetry.
	owner *Instrumentation
}

// Prepare instruments subsequent executions without retaining statement text.
func (c *sqlConn) Prepare(query string) (driver.Stmt, error) {
	s, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &sqlStmt{Stmt: s, conn: c}, nil
}

// PrepareContext honors optional context-aware statement preparation.
func (c *sqlConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if next, ok := c.Conn.(driver.ConnPrepareContext); ok {
		s, err := next.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return &sqlStmt{Stmt: s, conn: c}, nil
	}
	stmt, err := c.Prepare(query)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return stmt, nil
}

// BeginTx preserves transaction option validation for legacy drivers.
func (c *sqlConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next, hasContext := c.Conn.(driver.ConnBeginTx)
	if !hasContext && (options.Isolation != 0 || options.ReadOnly) {
		return nil, errors.New("sql: transaction options unsupported by driver")
	}
	ctx, scope := observe.Start(ctx, c.owner, observe.Operation{Component: "sql", Name: "transaction", Kind: observe.KindClient})
	var tx driver.Tx
	var err error
	if hasContext {
		tx, err = next.BeginTx(ctx, options)
	} else {
		tx, err = c.Conn.Begin() //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
	}
	if err != nil {
		scope.End(result(err))
		return nil, err
	}
	if !hasContext {
		if err := ctx.Err(); err != nil {
			_ = tx.Rollback()
			scope.End(result(err))
			return nil, err
		}
	}
	return &sqlTx{Tx: tx, scope: scope}, nil
}

// ExecContext returns ErrSkip when database/sql must prepare the statement instead.
func (c *sqlConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next, hasContext := c.Conn.(driver.ExecerContext)
	legacy, hasLegacy := c.Conn.(driver.Execer) //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
	if !hasContext && !hasLegacy {
		return nil, driver.ErrSkip
	}
	ctx, end := c.owner.begin(ctx, "sql", "exec")
	var value driver.Result
	var err error
	if hasContext {
		value, err = next.ExecContext(ctx, query, args)
	} else {
		var values []driver.Value
		values, err = legacyArgs(args)
		if err == nil {
			value, err = legacy.Exec(query, values)
		}
	}
	end(err)
	return value, err
}

// QueryContext preserves query fallback and caller-owned row streams.
func (c *sqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next, hasContext := c.Conn.(driver.QueryerContext)
	legacy, hasLegacy := c.Conn.(driver.Queryer) //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
	if !hasContext && !hasLegacy {
		return nil, driver.ErrSkip
	}
	ctx, end := c.owner.begin(ctx, "sql", "query")
	var rows driver.Rows
	var err error
	if hasContext {
		rows, err = next.QueryContext(ctx, query, args)
	} else {
		var values []driver.Value
		values, err = legacyArgs(args)
		if err == nil {
			rows, err = legacy.Query(query, values)
		}
	}
	end(err)
	if err != nil {
		return rows, err
	}
	return &sqlRows{Rows: rows, owner: c.owner, ctx: ctx}, nil
}

// Ping preserves drivers that do not require explicit ping I/O.
func (c *sqlConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return ctx.Err()
}

// CheckNamedValue preserves optional connection-specific argument conversion.
func (c *sqlConn) CheckNamedValue(value *driver.NamedValue) error {
	if v, ok := c.Conn.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(value)
	}
	return driver.ErrSkip
}

// legacyArgs rejects named parameters unsupported by legacy driver methods.
func legacyArgs(args []driver.NamedValue) ([]driver.Value, error) {
	values := make([]driver.Value, len(args))
	for n, arg := range args {
		if arg.Name != "" {
			return nil, errors.New("sql: named parameters unsupported by legacy driver")
		}
		values[n] = arg.Value
	}
	return values, nil
}

// sqlStmt delegates statement ownership and preserves context execution fallbacks.
type sqlStmt struct {
	// Stmt belongs to database/sql.
	driver.Stmt
	// conn supplies driver conversion behavior and telemetry.
	conn *sqlConn
}

// CheckNamedValue preserves statement conversion before connection conversion.
func (s *sqlStmt) CheckNamedValue(value *driver.NamedValue) error {
	if v, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(value)
	}
	return s.conn.CheckNamedValue(value)
}

// ColumnConverter preserves legacy per-column conversion.
func (s *sqlStmt) ColumnConverter(index int) driver.ValueConverter {
	if v, ok := s.Stmt.(driver.ColumnConverter); ok { //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
		return v.ColumnConverter(index)
	}
	return driver.DefaultParameterConverter
}

// ExecContext preserves legacy prepared statement execution.
func (s *sqlStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, end := s.conn.owner.begin(ctx, "sql", "exec")
	var value driver.Result
	var err error
	if next, ok := s.Stmt.(driver.StmtExecContext); ok {
		value, err = next.ExecContext(ctx, args)
	} else {
		var values []driver.Value
		values, err = legacyArgs(args)
		if err == nil {
			value, err = s.Stmt.Exec(values) //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
		}
	}
	end(err)
	return value, err
}

// QueryContext preserves legacy prepared query execution.
func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, end := s.conn.owner.begin(ctx, "sql", "query")
	var rows driver.Rows
	var err error
	if next, ok := s.Stmt.(driver.StmtQueryContext); ok {
		rows, err = next.QueryContext(ctx, args)
	} else {
		var values []driver.Value
		values, err = legacyArgs(args)
		if err == nil {
			rows, err = s.Stmt.Query(values) //nolint:staticcheck // Preserve database/sql legacy driver fallback semantics.
		}
	}
	end(err)
	if err != nil {
		return rows, err
	}
	return &sqlRows{Rows: rows, owner: s.conn.owner, ctx: ctx}, nil
}

// sqlTx ends its live scope at confirmed commit or rollback.
type sqlTx struct {
	// Tx is the original transaction.
	driver.Tx
	// scope owns the corresponding live observation.
	scope observe.Scope
}

// Commit preserves the original commit outcome.
func (t *sqlTx) Commit() error { err := t.Tx.Commit(); t.scope.End(result(err)); return err }

// Rollback preserves the original rollback outcome.
func (t *sqlTx) Rollback() error { err := t.Tx.Rollback(); t.scope.End(result(err)); return err }

// sqlRows observes iteration failures and delegates optional row metadata.
type sqlRows struct {
	// Rows remains caller-owned through database/sql.
	driver.Rows
	// owner supplies error-only iteration scopes.
	owner *Instrumentation
	// ctx carries the execution trace correlation.
	ctx context.Context
}

// Next preserves EOF and observes iteration errors separately from execution latency.
func (r *sqlRows) Next(values []driver.Value) error {
	err := r.Rows.Next(values)
	if err != nil && err != io.EOF {
		_, end := r.owner.begin(r.ctx, "sql", "rows")
		end(err)
	}
	return err
}

// HasNextResultSet preserves multi-result support.
func (r *sqlRows) HasNextResultSet() bool {
	if n, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return n.HasNextResultSet()
	}
	return false
}

// NextResultSet delegates optional result-set advancement.
func (r *sqlRows) NextResultSet() error {
	if n, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return n.NextResultSet()
	}
	return io.EOF
}

// ColumnTypeDatabaseTypeName preserves backend type names.
func (r *sqlRows) ColumnTypeDatabaseTypeName(index int) string {
	if v, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return v.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

// ColumnTypeLength preserves declared column length metadata.
func (r *sqlRows) ColumnTypeLength(index int) (int64, bool) {
	if v, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return v.ColumnTypeLength(index)
	}
	return 0, false
}

// ColumnTypeNullable preserves nullability metadata.
func (r *sqlRows) ColumnTypeNullable(index int) (bool, bool) {
	if v, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return v.ColumnTypeNullable(index)
	}
	return false, false
}

// ColumnTypePrecisionScale preserves numeric metadata.
func (r *sqlRows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	if v, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return v.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

// ColumnTypeScanType preserves the backend's preferred scan type.
func (r *sqlRows) ColumnTypeScanType(index int) reflect.Type {
	if v, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return v.ColumnTypeScanType(index)
	}
	return reflect.TypeFor[any]()
}
