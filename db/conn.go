package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rqlite/go-sqlite3"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/progress"
)

// ErrInvalidRandomSeed is returned when a request asks for its seed to be
// used, and the seed is not the length a seed must be.
var ErrInvalidRandomSeed = errors.New("invalid random seed")

// Conn is one connection to the database, and the unit of work: every
// statement runs on a connection, and a connection runs one thing at a time.
// Whether a connection can write is fixed when it is opened. Close returns
// the connection to the pool it was borrowed from.
type Conn struct {
	conn   *sql.Conn
	logger *log.Logger

	// clock sets the time SQLite sees as the current time on this
	// connection. It is nil if that time cannot be set, which is the case
	// for every read-only connection.
	clock *sqlite3.ClockVFS

	// seededRandom is whether the random values SQLite generates on this
	// connection can be fixed by a seed. It is false for every read-only
	// connection.
	seededRandom bool

	// rollbackOnClose is set for connections from the reader pool.
	rollbackOnClose bool

	// pragmaPolicy is shared by connections from the same pool.
	pragmaPolicy *sqlite3.PragmaPolicy

	release   func() error
	closeOnce sync.Once
	closeErr  error
}

func newConn(conn *sql.Conn, logger *log.Logger) *Conn {
	return &Conn{conn: conn, logger: logger}
}

// Close returns the connection to its pool. It rolls back any transaction
// left open on a reader and discards the reader if cleanup fails.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.returnToPool()
		if c.release != nil {
			c.closeErr = errors.Join(c.closeErr, c.release())
		}
	})
	return c.closeErr
}

func (c *Conn) returnToPool() error {
	if c.rollbackOnClose {
		// A read transaction can span several queries. End it before the
		// reader goes idle so it cannot block WAL checkpoints.
		open, err := c.InTransaction()
		if err == nil && open {
			err = c.exec(context.Background(), "ROLLBACK")
		}
		if err != nil {
			// Returning ErrBadConn from Raw makes database/sql discard the
			// underlying connection instead of lending it to another caller.
			return c.conn.Raw(func(any) error {
				return errors.Join(fmt.Errorf("reset reader: %w", err), driver.ErrBadConn)
			})
		}
	}
	return c.conn.Close()
}

// randomSeed returns the seed of the request as the array a connection is
// seeded with. A request carries its seed as bytes, which can be of any
// length, so this is the one place the length has to be checked as the
// request is executed. From here on the compiler checks it.
func randomSeed(req *command.Request) ([sqlite3.RandomSeedSize]byte, error) {
	if len(req.RandomSeed) != sqlite3.RandomSeedSize {
		return [sqlite3.RandomSeedSize]byte{}, fmt.Errorf("%w: length is %d bytes, must be %d",
			ErrInvalidRandomSeed, len(req.RandomSeed), sqlite3.RandomSeedSize)
	}
	return [sqlite3.RandomSeedSize]byte(req.RandomSeed), nil
}

// seedRandom sets the seed for the values random() and randomblob() return
// on this connection, and starts their sequence afresh. The seed remains in
// place until unseedRandom is called.
func (c *Conn) seedRandom(seed [sqlite3.RandomSeedSize]byte) error {
	err := c.conn.Raw(func(driverConn any) error {
		return driverConn.(*sqlite3.SQLiteConn).SeedRandom(seed)
	})
	if err != nil {
		// The other nodes may well have set the seed, so the request must
		// not fail here as if it had failed on every node.
		return &FatalError{err: fmt.Errorf("failed to set random seed: %w", err)}
	}
	return nil
}

// unseedRandom removes the seed, so random() and randomblob() return real
// random values on this connection again.
func (c *Conn) unseedRandom() {
	err := c.conn.Raw(func(driverConn any) error {
		return driverConn.(*sqlite3.SQLiteConn).UnseedRandom()
	})
	if err != nil {
		c.logger.Printf("failed to remove random seed: %s", err)
	}
}

type execerQueryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Execute runs statements that modify the database.
// The earlier of the context's deadline and the request's timeout bounds
// the entire request.
func (c *Conn) Execute(ctx context.Context, req *command.Request, xTime bool) (allResults []*command.ExecuteQueryResponse, retErr error) {
	stmts := trimTrailingEmptyStatements(req.GetStatements())
	if len(stmts) == 0 {
		return nil, nil
	}
	defer func() { retErr = classifyError(retErr) }()

	if req.DbTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DbTimeout))
		defer cancel()
	}

	// The seed is set once for the whole request, so the random values
	// SQLite generates run as one sequence through every statement, and
	// through the commit if there is one.
	if req.PinRandom && len(req.RandomSeed) != 0 && c.seededRandom {
		seed, err := randomSeed(req)
		if err != nil {
			return nil, err
		}
		if err := c.seedRandom(seed); err != nil {
			return nil, err
		}
		defer c.unseedRandom()
	}

	eqer := execerQueryer(c.conn)
	var tx *sql.Tx
	if req.Transaction {
		numETx.Add(1)
		var err error
		tx, err = c.conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer func() {
			if tx != nil {
				preserveFatalError(&retErr, tx.Rollback())
			}
		}()
		eqer = tx
	}

	// handleError sets the error field on the given result. It returns
	// whether the caller should continue processing or break.
	handleError := func(result *command.ExecuteQueryResponse, err error) bool {
		err = classifyError(err)
		if isFatalError(err) {
			retErr = err
		}
		numExecutionErrors.Add(1)
		if result == nil {
			result = &command.ExecuteQueryResponse{}
		}
		result.Result = &command.ExecuteQueryResponse_E{
			E: newExecuteResultError(err),
		}
		allResults = append(allResults, result)
		if tx != nil {
			preserveFatalError(&retErr, tx.Rollback())
			tx = nil
			return false
		}
		if req.RollbackOnError {
			// Use a background context here since the original context may have been canceled or hit its deadline,
			// and we want to ensure the rollback goes through.
			_, rollbackErr := c.executeStmt(context.Background(), &command.Statement{Sql: "ROLLBACK"}, false, false, eqer,
				time.Duration(req.DbTimeout))
			preserveFatalError(&retErr, rollbackErr)
			return false
		}
		return retErr == nil
	}

	// Execute each statement.
	for _, stmt := range stmts {
		ss := stmt.Sql
		if ss == "" {
			continue
		}

		result, err := c.executeStmt(ctx, stmt, req.PinTime, xTime, eqer, time.Duration(req.DbTimeout))
		if err != nil {
			if handleError(result, err) {
				continue
			}
			break
		}
		allResults = append(allResults, result)
	}

	if tx != nil {
		retErr = c.commit(tx, stmts[len(stmts)-1], req.PinTime)
	}
	return allResults, retErr
}

func trimTrailingEmptyStatements(stmts []*command.Statement) []*command.Statement {
	for len(stmts) > 0 && stmts[len(stmts)-1].GetSql() == "" {
		stmts = stmts[:len(stmts)-1]
	}
	return stmts
}

// commit pins the last statement's time because SQLite can still write rows
// during commit, for example when FTS5 flushes its index and fires a trigger.
func (c *Conn) commit(tx *sql.Tx, lastStmt *command.Statement, pinTime bool) error {
	if ns := lastStmt.GetTimestamp().GetUnixNano(); pinTime && ns != 0 && c.clock != nil {
		c.clock.Pin(time.Unix(0, ns))
		defer c.clock.Unpin()
	}
	return tx.Commit()
}

// executeStmt runs a write that has not yet been classified.
func (c *Conn) executeStmt(ctx context.Context, stmt *command.Statement, pinTime, xTime bool, eq execerQueryer, timeout time.Duration) (*command.ExecuteQueryResponse, error) {
	return c.executeStmtWithInfo(ctx, stmt, nil, pinTime, xTime, eq, timeout)
}

// executeStmtWithInfo runs a write using its classification on this connection.
// If info is nil, it inspects the statement only when needed to detect RETURNING.
// If pinTime is set and the statement carries a timestamp, SQLite sees that
// timestamp as the current time, to the millisecond.
func (c *Conn) executeStmtWithInfo(ctx context.Context, stmt *command.Statement, info *StmtInfo, pinTime, xTime bool, eq execerQueryer, timeout time.Duration) (res *command.ExecuteQueryResponse, retErr error) {
	if ns := stmt.GetTimestamp().GetUnixNano(); pinTime && ns != 0 && c.clock != nil {
		c.clock.Pin(time.Unix(0, ns))
		defer c.clock.Unpin()
	}
	defer func() {
		if retErr != nil {
			retErr = classifyError(rewriteContextTimeout(retErr, ErrExecuteTimeout))
			if res != nil {
				res.Result = &command.ExecuteQueryResponse_E{
					E: newExecuteResultError(retErr),
				}
			}
		} else if res != nil && res.GetE().GetError() == "" && res.GetQ().GetError() == "" {
			res.Mutated = true
		}
	}()
	response := &command.ExecuteQueryResponse{}
	start := time.Now()

	parameters, err := parametersToValues(stmt.Parameters)
	if err != nil {
		response.Result = &command.ExecuteQueryResponse_E{
			E: newExecuteResultError(err),
		}
		return response, err
	}

	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	// Reject an expired request before passing a later statement to SQLite,
	// which may finish a fast write before observing context cancellation.
	if err := ctx.Err(); err != nil {
		return response, err
	}

	query := stmt.ForceQuery
	if info != nil {
		query = query || (info.ReturnsRows && !isPragma(stmt.Sql))
	} else if !query && mayHaveReturning(stmt.Sql) && !isPragma(stmt.Sql) {
		info, err := c.StmtInfo(stmt.Sql)
		if err != nil {
			return response, err
		}
		query = info.ReturnsRows && !info.ReadOnly && !info.Explain
	}
	if query {
		numExecutionsForceQueries.Add(1)
		rows, err := c.queryStmt(ctx, stmt, xTime, eq)
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_Q{
				Q: newQueryRowsError(err),
			}
			return response, err
		}
		response.Result = &command.ExecuteQueryResponse_Q{
			Q: rows,
		}
	} else {
		changesBefore, err := c.totalChanges()
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_E{
				E: newExecuteResultError(err),
			}
			return response, err
		}
		result, err := eq.ExecContext(ctx, stmt.Sql, parameters...)
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_E{
				E: newExecuteResultError(err),
			}
			return response, err
		}
		if ctx.Err() != nil {
			return response, ctx.Err()
		}
		if result == nil {
			return response, nil
		}

		lid, err := result.LastInsertId()
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_E{
				E: newExecuteResultError(err),
			}
			return response, err
		}

		ra, err := result.RowsAffected()
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_E{
				E: newExecuteResultError(err),
			}
			return response, err
		}

		// SQLite keeps the last insert ID and the rows-affected count on the
		// connection, and only a statement which changes rows updates them.
		// After any other statement they still hold the values left by an
		// earlier statement, which are not part of this statement's result.
		changesAfter, err := c.totalChanges()
		if err != nil {
			response.Result = &command.ExecuteQueryResponse_E{
				E: newExecuteResultError(err),
			}
			return response, err
		}
		if changesAfter == changesBefore {
			lid, ra = 0, 0
		}

		tf := float64(0)
		if xTime {
			tf = time.Since(start).Seconds()
		}

		response.Result = &command.ExecuteQueryResponse_E{
			E: &command.ExecuteResult{
				LastInsertId: lid,
				RowsAffected: ra,
				Time:         tf,
			},
		}
	}
	return response, nil
}

// mayHaveReturning checks for the keyword without allocating a copy of the
// SQL. A match only means SQLite needs to inspect the statement.
func mayHaveReturning(sql string) bool {
	const keyword = "RETURNING"
	for i := 0; i+len(keyword) <= len(sql); i++ {
		if (sql[i] == 'R' || sql[i] == 'r') && strings.EqualFold(sql[i:i+len(keyword)], keyword) {
			return true
		}
	}
	return false
}

// isPragma identifies PRAGMAs such as journal_mode that SQLite may classify
// as writes with result columns. They keep their usual execute response.
func isPragma(sql string) bool {
	for {
		token, rest := nextPragmaToken(sql)
		if token != ";" {
			return strings.EqualFold(token, "PRAGMA")
		}
		sql = rest
	}
}

// totalChanger is a driver connection which counts the rows changed on it.
type totalChanger interface {
	TotalChanges() int64
}

// totalChanges returns the number of rows inserted, updated, or deleted on
// this connection since it was opened. Only a statement which changes rows
// moves the count.
func (c *Conn) totalChanges() (int64, error) {
	var n int64
	err := c.conn.Raw(func(driverConn any) error {
		n = driverConn.(totalChanger).TotalChanges()
		return nil
	})
	return n, err
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Query runs statements that return rows but do not modify the database.
// The earlier of the context's deadline and the request's timeout bounds
// the entire request.
func (c *Conn) Query(ctx context.Context, req *command.Request, xTime bool) ([]*command.QueryRows, error) {
	if req.DbTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DbTimeout))
		defer cancel()
	}

	var err error

	queryer := queryer(c.conn)
	var tx *sql.Tx
	if req.Transaction {
		numQTx.Add(1)
		tx, err = c.conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback() // Will be ignored if tx is committed
		queryer = tx
	}

	var allRows []*command.QueryRows
	for _, stmt := range req.Statements {
		sql := stmt.Sql
		if sql == "" {
			continue
		}

		var rows *command.QueryRows
		var err error

		rows, err = c.queryStmt(ctx, stmt, xTime, queryer)
		if err != nil {
			rows = newQueryRowsError(err)
			// Remap the message if necessary for backwards compatibility
			// reasons. The structured error retains the SQLite codes.
			se := NewSQLiteErrorFromError(err)
			if se != nil && se.ReadOnlyError() {
				rows.Error = ErrQueryWrite.Error()
			}
		}
		if req.QualifyColumns && rows != nil && rows.Error == "" {
			if qErr := c.qualifyColumns(stmt.Sql, rows); qErr != nil {
				c.logger.Printf("qualify columns: %s", qErr.Error())
			}
		}
		allRows = append(allRows, rows)
	}

	if tx != nil {
		err = tx.Commit()
	}
	return allRows, err
}

func (c *Conn) queryStmt(ctx context.Context, stmt *command.Statement, xTime bool, q queryer) (retRows *command.QueryRows, retErr error) {
	defer func() {
		if retErr != nil {
			retErr = classifyError(rewriteContextTimeout(retErr, ErrQueryTimeout))
			if retRows != nil {
				setQueryRowsError(retRows, retErr)
			}
		}
	}()
	rows := &command.QueryRows{}
	start := time.Now()
	forceStall := stmt.ForceStall

	parameters, err := parametersToValues(stmt.Parameters)
	if err != nil {
		numQueryErrors.Add(1)
		setQueryRowsError(rows, err)
		return rows, nil
	}

	rs, err := q.QueryContext(ctx, stmt.Sql, parameters...)
	if err != nil {
		numQueryErrors.Add(1)
		setQueryRowsError(rows, err)
		return rows, err
	}
	defer func() { preserveFatalError(&retErr, rs.Close()) }()

	columns, err := rs.Columns()
	if err != nil {
		return nil, err
	}

	types, err := rs.ColumnTypes()
	if err != nil {
		return nil, err
	}
	xTypes := make([]string, len(types))
	for i := range types {
		xTypes[i] = strings.ToLower(types[i].DatabaseTypeName())
	}
	needsQueryTypes := containsEmptyType(xTypes)

	dest := make([]any, len(columns))
	ptrs := make([]any, len(dest))
	for rs.Next() && (len(columns) > 0 || forceStall) {
		for i := range ptrs {
			ptrs[i] = &dest[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			return nil, err
		}
		params, err := normalizeRowParameters(dest, xTypes)
		if err != nil {
			return nil, err
		}
		rows.Values = append(rows.Values, &command.Values{
			Parameters: params,
		})

		// Fault-injection tests stall the first row until the query is canceled.
		if forceStall {
			<-ctx.Done()
			c.logger.Printf("forced stall on query cancelled: %s", ctx.Err().Error())
			forceStall = false
		}

		// One-time population of any empty types, using the values in the
		// first row.
		if needsQueryTypes {
			if err := populateEmptyTypes(xTypes, params); err != nil {
				return nil, err
			}
			needsQueryTypes = false
		}
	}

	// Check for errors from iterating over rows.
	if err := rs.Err(); err != nil {
		numQueryErrors.Add(1)
		return rows, err
	}

	if xTime {
		rows.Time = time.Since(start).Seconds()
	}

	rows.Columns = columns
	rows.Types = xTypes
	return rows, nil
}

// Request runs statements that may be a mix of executes and queries. Each
// statement is classified on this connection before it runs, so queries in a
// transaction see the writes that came before them.
// The earlier of the context's deadline and the request's timeout bounds
// the entire request.
func (c *Conn) Request(ctx context.Context, req *command.Request, xTime bool) (eqResponse []*command.ExecuteQueryResponse, retErr error) {
	stmts := trimTrailingEmptyStatements(req.GetStatements())
	if len(stmts) == 0 {
		return nil, nil
	}
	defer func() { retErr = classifyError(retErr) }()

	if req.DbTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.DbTimeout))
		defer cancel()
	}

	// The seed is set once for the whole request, so the random values
	// SQLite generates run as one sequence through every statement, and
	// through the commit if there is one.
	if req.PinRandom && len(req.RandomSeed) != 0 && c.seededRandom {
		seed, err := randomSeed(req)
		if err != nil {
			return nil, err
		}
		if err := c.seedRandom(seed); err != nil {
			return nil, err
		}
		defer c.unseedRandom()
	}

	var err error
	eq := execerQueryer(c.conn)
	var tx *sql.Tx
	if req.Transaction {
		numRTx.Add(1)
		tx, err = c.conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer func() {
			if tx != nil {
				preserveFatalError(&retErr, tx.Rollback())
			}
		}()
		eq = tx
	}

	// abortOnError indicates whether the caller should continue
	// processing or break.
	abortOnError := func(err error) bool {
		err = classifyError(err)
		if isFatalError(err) {
			retErr = err
		}
		if err != nil && tx != nil {
			preserveFatalError(&retErr, tx.Rollback())
			tx = nil
			return true
		}
		return retErr != nil
	}

	for _, stmt := range stmts {
		ss := stmt.Sql
		if ss == "" {
			continue
		}

		info, err := c.StmtInfo(ss)
		if err != nil {
			eqResponse = append(eqResponse, &command.ExecuteQueryResponse{
				Result: &command.ExecuteQueryResponse_E{
					E: newExecuteResultError(err),
				},
			})
			if abortOnError(err) {
				break
			}
			continue
		}

		if info.ReadOnly || info.Explain {
			rows, opErr := func() (*command.QueryRows, error) {
				if ns := stmt.GetTimestamp().GetUnixNano(); req.PinTime && ns != 0 && c.clock != nil {
					c.clock.Pin(time.Unix(0, ns))
					defer c.clock.Unpin()
				}
				return c.queryStmt(ctx, stmt, xTime, eq)
			}()
			if req.QualifyColumns && rows != nil && rows.Error == "" {
				if qErr := c.qualifyColumns(stmt.Sql, rows); qErr != nil {
					if qErr = classifyError(qErr); isFatalError(qErr) {
						return eqResponse, qErr
					}
					c.logger.Printf("qualify columns: %s", qErr.Error())
				}
			}
			eqResponse = append(eqResponse, createEQQueryResponse(rows, opErr))
			if abortOnError(opErr) {
				break
			}
		} else {
			result, opErr := c.executeStmtWithInfo(ctx, stmt, &info, req.PinTime, xTime, eq, time.Duration(req.DbTimeout))
			eqResponse = append(eqResponse, result)
			if abortOnError(opErr) {
				break
			}
		}
	}

	if tx != nil {
		retErr = c.commit(tx, stmts[len(stmts)-1], req.PinTime)
	}
	return eqResponse, retErr
}

// Dump writes a consistent snapshot of the database in SQL text format.
// This function can be called when changes to the database are in flight.
// It returns the number of bytes written to w, even when it returns an error.
//
// The dump recreates virtual tables through their modules and restores the
// data in their shadow tables without requiring writable_schema.
//
// When table names are given, the dump carries those tables and their data, plus
// the indexes and triggers that belong to them. A virtual table brings its
// shadow tables with it. Views are written out as they
// are, filtered or not, so a view that reads from a table the dump does not
// carry is created but cannot be queried. The dump itself still loads, since
// SQLite resolves the tables a view reads from when the view is used, not when it
// is created.
func (c *Conn) Dump(w io.Writer, tableNames ...string) (n int, retErr error) {
	cw := progress.NewCountingWriter(w)
	defer func() { n = int(cw.Count()) }()
	ctx := context.Background()

	// Keep schema and data reads on one snapshot, even if writes commit while
	// the dump is being streamed. End the read transaction on every exit path.
	// Because we need the transaction to span multiple queries we manually
	// manage the transaction.
	if _, err := c.conn.ExecContext(ctx, "BEGIN"); err != nil {
		return 0, err
	}
	defer func() {
		if _, err := c.conn.ExecContext(ctx, "ROLLBACK"); retErr == nil {
			retErr = err
		}
	}()

	// Convenience function to convert string query to protobuf.
	commReq := func(query string) *command.Request {
		return &command.Request{
			Statements: []*command.Statement{
				{
					Sql: query,
				},
			},
		}
	}

	if _, err := cw.Write([]byte("PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\n")); err != nil {
		return 0, err
	}

	// Get the schema.
	rows, err := c.Query(ctx, DumpTablesReq(tableNames...), false)
	if err != nil {
		return 0, err
	}
	if rows[0].Error != "" {
		return 0, errors.New(rows[0].Error)
	}
	for _, v := range rows[0].Values {
		table, kind := v.Parameters[0].GetS(), v.Parameters[1].GetS()
		tableIndent := strings.ReplaceAll(table, `"`, `""`)
		stmt := v.Parameters[2].GetS()
		switch {
		case kind == "shadow", table == "sqlite_sequence":
			// CREATE VIRTUAL TABLE creates and may populate its shadow
			// tables. Replace those initial rows with the saved contents.
			stmt = fmt.Sprintf(`DELETE FROM "%s"`, tableIndent)
		case table == "sqlite_stat1":
			stmt = `ANALYZE "sqlite_master"`
		case strings.HasPrefix(table, "sqlite_"):
			continue
		}
		if _, err := cw.Write(fmt.Appendf(nil, "%s;\n", stmt)); err != nil {
			return 0, err
		}
		if kind == "virtual" {
			continue
		}

		r, err := c.Query(ctx, commReq(fmt.Sprintf(`PRAGMA table_info("%s")`, tableIndent)), false)
		if err != nil {
			return 0, err
		}
		if r[0].Error != "" {
			return 0, errors.New(r[0].Error)
		}
		var values []string
		for _, vv := range r[0].Values {
			col := strings.ReplaceAll(vv.Parameters[1].GetS(), `"`, `""`)
			// quote() truncates TEXT at NUL, and casting bytes back to TEXT
			// depends on the database encoding. Double quotes within the SQL
			// literal and encode ~ as ~1 before substituting ~0 for NUL below.
			// Restore in reverse order, e.g. 'a~10~0b' becomes 'a~0<NUL>b'.
			values = append(values, fmt.Sprintf(`'||CASE
				WHEN typeof("%[1]s") = 'text' AND instr("%[1]s", char(0))
				THEN 'replace(replace(''' || replace(replace("%[1]s", char(39), char(39,39)), '~', '~1')
					|| ''',''~0'',char(0)),''~1'',''~'')'
				ELSE quote("%[1]s") END||'`, col))
		}

		query := fmt.Sprintf(`SELECT 'INSERT INTO "%s" VALUES(%s)' FROM "%s";`,
			strings.ReplaceAll(tableIndent, "'", "''"),
			strings.Join(values, ","),
			tableIndent)
		r, err = c.Query(ctx, commReq(query), false)

		if err != nil {
			return 0, err
		}
		if r[0].Error != "" {
			return 0, errors.New(r[0].Error)
		}
		for _, x := range r[0].Values {
			// Only the escaped TEXT above can contain a literal NUL.
			y := strings.ReplaceAll(x.Parameters[0].GetS(), "\x00", "~0") + ";\n"
			if _, err := cw.Write([]byte(y)); err != nil {
				return 0, err
			}
		}
	}

	// Do indexes, triggers, and views.
	objs, err := c.schemaObjects(ctx)
	if err != nil {
		return 0, err
	}
	for _, o := range objs.Filter(tableNames) {
		if _, err := cw.Write(fmt.Appendf(nil, "%s;\n", o.sql)); err != nil {
			return 0, err
		}
	}

	_, err = cw.Write([]byte("COMMIT;\n"))
	return 0, err
}

// StmtInfo describes the first statement SQLite prepares from a SQL string.
type StmtInfo struct {
	ReadOnly    bool // For EXPLAIN, SQLite reports this for the underlying statement.
	ReturnsRows bool // The statement has result columns, even if it produces zero rows.
	Explain     bool // EXPLAIN or EXPLAIN QUERY PLAN.
}

// StmtInfo prepares the statement on this connection and reports its properties
// without stepping it.
func (c *Conn) StmtInfo(sql string) (StmtInfo, error) {
	var info StmtInfo
	err := c.conn.Raw(func(driverConn any) error {
		drvStmt, err := driverConn.(*sqlite3.SQLiteConn).Prepare(sql)
		if err != nil {
			return err
		}
		stmt := drvStmt.(*sqlite3.SQLiteStmt)
		info = StmtInfo{
			ReadOnly:    stmt.Readonly(),
			ReturnsRows: stmt.ColumnCount() > 0,
			Explain:     stmt.IsExplain(),
		}
		return drvStmt.Close()
	})
	return info, err
}

// StmtReadOnly reports SQLite's read-only classification of the statement.
func (c *Conn) StmtReadOnly(sql string) (bool, error) {
	info, err := c.StmtInfo(sql)
	return info.ReadOnly, err
}

// schemaObjects returns every index, trigger and view of the database, in
// the order they were created.
func (c *Conn) schemaObjects(ctx context.Context) (schemaObjects, error) {
	req := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `SELECT "type", "tbl_name", "sql" FROM "sqlite_master"
					  WHERE "sql" NOT NULL AND "type" IN ('index', 'trigger', 'view')
					  ORDER BY "rowid"`,
			},
		},
	}

	rows, err := c.Query(ctx, req, false)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	if rows[0].Error != "" {
		return nil, fmt.Errorf("failed to read schema objects: %s", rows[0].Error)
	}

	objs := make(schemaObjects, 0, len(rows[0].Values))
	for _, v := range rows[0].Values {
		objs = append(objs, schemaObject{
			typ:     v.Parameters[0].GetS(),
			tblName: v.Parameters[1].GetS(),
			sql:     v.Parameters[2].GetS(),
		})
	}
	return objs, nil
}

// qualifyColumns prefixes each column name in rows with its originating table name.
func (c *Conn) qualifyColumns(query string, rows *command.QueryRows) error {
	if len(rows.Columns) == 0 {
		return nil
	}

	var tableNames []string
	err := c.conn.Raw(func(driverConn any) error {
		sqliteConn := driverConn.(*sqlite3.SQLiteConn)
		stmt, err := sqliteConn.Prepare(query)
		if err != nil {
			return err
		}
		sqliteStmt := stmt.(*sqlite3.SQLiteStmt)
		tableNames = make([]string, len(rows.Columns))
		for i := range rows.Columns {
			tableNames[i] = sqliteStmt.ColumnTableName(i)
		}
		return stmt.Close()
	})
	if err != nil {
		return err
	}
	for i, col := range rows.Columns {
		if tableNames[i] != "" {
			rows.Columns[i] = tableNames[i] + "." + col
		}
	}
	return nil
}

// CopyFrom copies the contents of the database behind src into the database
// behind this connection, using the SQLite online backup API. It can be called
// while changes to the source database are in flight.
func (c *Conn) CopyFrom(src *Conn) error {
	var dstSQLiteConn *sqlite3.SQLiteConn

	bf := func(driverConn any) error {
		srcSQLiteConn := driverConn.(*sqlite3.SQLiteConn)
		return copyDatabaseConnection(dstSQLiteConn, srcSQLiteConn)
	}
	return c.conn.Raw(
		func(driverConn any) error {
			dstSQLiteConn = driverConn.(*sqlite3.SQLiteConn)
			return src.conn.Raw(bf)
		})
}

func copyDatabaseConnection(dst, src *sqlite3.SQLiteConn) error {
	bk, err := dst.Backup("main", src, "main")
	if err != nil {
		return err
	}

	for {
		done, err := bk.Step(-1)
		if err != nil {
			numBackupStepErrors.Add(1)
			_ = bk.Finish() // Return the outer error
			return err
		}
		if done {
			numBackupStepDones.Add(1)
			break
		}
		numBackupSleeps.Add(1)
		time.Sleep(bkDelay)
	}
	return bk.Finish()
}

// exec runs a statement that returns no rows on the connection.
func (c *Conn) exec(ctx context.Context, query string) error {
	_, err := c.conn.ExecContext(ctx, query)
	return err
}

// internalPragma runs one rqlite maintenance PRAGMA. Neither argument may
// contain client SQL. The driver connection stays locked until the original
// policy is restored. A failed restoration discards the connection.
func (c *Conn) internalPragma(name, value string) ([]string, error) {
	// runPragma consumes and closes all rows while the caller holds the
	// driver connection. An empty value selects the argument-free form.
	runPragma := func(conn *sqlite3.SQLiteConn, name, value string) (result []string, retErr error) {
		stmt := "PRAGMA " + name
		if value != "" {
			stmt += "=" + value
		}
		rows, err := conn.Query(stmt, nil)
		if err != nil {
			return nil, err
		}
		defer func() {
			if err := rows.Close(); retErr == nil {
				retErr = err
			}
		}()
		row := make([]driver.Value, len(rows.Columns()))
		for {
			if err := rows.Next(row); err == io.EOF {
				return result, nil
			} else if err != nil {
				return nil, err
			}
			if len(row) != 1 {
				return nil, fmt.Errorf("PRAGMA %s returned %d columns, want 1", name, len(row))
			}
			result = append(result, fmt.Sprint(row[0]))
		}
	}
	var result []string
	err := c.conn.Raw(func(raw any) (retErr error) {
		conn := raw.(*sqlite3.SQLiteConn)
		if policy := maintenancePolicy(*c.pragmaPolicy, name, value != ""); policy != nil {
			if err := conn.RegisterPragmaAuthorizer(*policy); err != nil {
				return err
			}
			defer func() {
				if err := conn.RegisterPragmaAuthorizer(*c.pragmaPolicy); err != nil {
					retErr = errors.Join(retErr, fmt.Errorf("restore PRAGMA policy: %w", err), driver.ErrBadConn)
				}
			}()
		}
		result, retErr = runPragma(conn, name, value)
		return retErr
	})
	return result, err
}

// Only accept a single ANALYZE of a quoted table in the main database.
// SQLite doubles embedded double quotes in the table name.
var analyzeStatementRE = regexp.MustCompile(`^ANALYZE "main"\."(?:[^"\x00]|"")*"$`)

func (c *Conn) analyzeStatements(limit int) ([]string, error) {
	const debug = 0x01 // Report optimizations without performing them.
	rows, err := c.internalPragma("optimize", fmt.Sprintf("0x%x", OptimizeAll|debug))
	if err != nil {
		return nil, err
	}

	var stmts []string
	for _, stmt := range rows {
		if !analyzeStatementRE.MatchString(stmt) {
			return nil, fmt.Errorf("unexpected PRAGMA optimize result: %q", stmt)
		}
		if len(stmts) == 0 {
			stmts = append(stmts, fmt.Sprintf("PRAGMA analysis_limit=%d", limit))
		}
		stmts = append(stmts, stmt)
	}
	return stmts, nil
}

// Checkpoint runs a WAL checkpoint on the main database. The busy timeout of
// the connection bounds how long the checkpoint waits for readers.
func (c *Conn) Checkpoint(mode CheckpointMode) (*CheckpointMeta, error) {
	if mode != CheckpointRestart && mode != CheckpointTruncate {
		return nil, fmt.Errorf("unsupported checkpoint mode %d", mode)
	}
	meta := &CheckpointMeta{}
	err := c.conn.Raw(func(driverConn any) error {
		busy, pages, moved, err := driverConn.(*sqlite3.SQLiteConn).WALCheckpoint("main", sqlite3.CheckpointMode(mode))
		if busy {
			meta.Code = 1
		}
		meta.Pages = pages
		meta.Moved = moved
		return err
	})
	if err != nil {
		return nil, err
	}
	return meta, nil
}

// AutoCheckpoint returns the automatic checkpoint setting of the connection.
func (c *Conn) AutoCheckpoint() (int, error) {
	var n int
	err := c.conn.QueryRowContext(context.Background(), "PRAGMA wal_autocheckpoint").Scan(&n)
	return n, err
}

// BusyTimeout returns the busy timeout of the connection, in milliseconds.
func (c *Conn) BusyTimeout() (int, error) {
	values, err := c.internalPragma("busy_timeout", "")
	if err != nil {
		return 0, err
	}
	if len(values) != 1 {
		return 0, fmt.Errorf("unexpected busy_timeout result: %v", values)
	}
	return strconv.Atoi(values[0])
}

// SetBusyTimeout sets the busy timeout of the connection, in milliseconds.
func (c *Conn) SetBusyTimeout(ms int) error {
	_, err := c.internalPragma("busy_timeout", strconv.Itoa(ms))
	return err
}

// SynchronousMode returns the synchronous mode of the connection.
func (c *Conn) SynchronousMode() (SynchronousMode, error) {
	var n int
	if err := c.conn.QueryRowContext(context.Background(), "PRAGMA synchronous").Scan(&n); err != nil {
		return 0, err
	}
	return SynchronousModeFromInt(n)
}

// SetSynchronousMode sets the synchronous mode of the connection.
func (c *Conn) SetSynchronousMode(mode SynchronousMode) error {
	if _, err := c.internalPragma("synchronous", fmt.Sprintf("%s", mode)); err != nil {
		return fmt.Errorf("failed to set synchronous mode to %s: %s", mode, err.Error())
	}
	return nil
}

// InTransaction returns whether a transaction is open on the connection.
func (c *Conn) InTransaction() (bool, error) {
	var autoCommit bool
	if err := c.conn.Raw(func(driverConn any) error {
		sqliteConn, ok := driverConn.(*sqlite3.SQLiteConn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type: %T", driverConn)
		}
		autoCommit = sqliteConn.AutoCommit()
		return nil
	}); err != nil {
		return false, err
	}
	return !autoCommit, nil
}

// pragmas reads the named pragmas on the connection.
func (c *Conn) pragmas(names []string) (map[string]string, error) {
	m := make(map[string]string, len(names))
	for _, p := range names {
		var s string
		if err := c.conn.QueryRowContext(context.Background(), fmt.Sprintf("PRAGMA %s", p)).Scan(&s); err != nil {
			return nil, err
		}
		m[p] = s
	}
	return m, nil
}
