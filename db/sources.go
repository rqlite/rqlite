package db

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rqlite/go-sqlite3"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// clockVFSSeq numbers the clock VFSs registered by this process, so that
// each has a name of its own.
var clockVFSSeq atomic.Uint64

// registerClockVFS registers a private clock for one connection pool.
func registerClockVFS() (*sqlite3.ClockVFS, error) {
	clock, err := sqlite3.RegisterClockVFS(fmt.Sprintf("rqlite-clock-%d", clockVFSSeq.Add(1)))
	if err != nil {
		return nil, fmt.Errorf("failed to register clock VFS: %w", err)
	}
	return clock, nil
}

// pool is where connections of one role come from. It owns a database/sql
// pool built from one connector, so every connection it hands out was
// opened the same way.
type pool struct {
	sqlDB  *sql.DB
	dsn    string
	logger *log.Logger

	// clock is the clock the connections were opened with, which is what
	// lets the time SQLite sees as the current time be set on them. It is
	// nil if they were opened without one.
	clock *sqlite3.ClockVFS

	// seededRandom is whether the connections were opened with random
	// functions which can be seeded.
	seededRandom bool

	// pragmaPolicy is shared by connections from the same pool.
	// Each new connection installs it before serving client SQL.
	pragmaPolicy *sqlite3.PragmaPolicy

	mu        sync.Mutex
	borrowers int // Includes acquisitions which are still waiting for a connection.
	closed    bool
	closeErr  error
}

// newPool takes ownership of clock, if supplied, and unregisters it once
// the pool has closed and all borrowed connections have been returned.
func newPool(cfg *ConnConfig, dsn string, logger *log.Logger, clock *sqlite3.ClockVFS, policy *sqlite3.PragmaPolicy) pool {
	sqlDB := sql.OpenDB(cfg.connector(dsn, *policy))
	sqlDB.SetConnMaxLifetime(0)
	return pool{
		sqlDB:        sqlDB,
		dsn:          dsn,
		logger:       logger,
		clock:        clock,
		seededRandom: cfg.SeededRandom,
		pragmaPolicy: policy,
	}
}

// acquire borrows a connection. The caller must close it.
func (p *pool) acquire(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, sql.ErrConnDone
	}
	p.borrowers++
	p.mu.Unlock()

	conn, err := p.sqlDB.Conn(ctx)
	if err != nil {
		p.release()
		return nil, err
	}
	c := newConn(conn, p.logger)
	c.pragmaPolicy = p.pragmaPolicy
	c.clock = p.clock
	c.seededRandom = p.seededRandom
	c.release = p.release
	return c, nil
}

// close stops acquisitions and closes the pool. A borrowed connection keeps
// its clock alive until it is returned, even if it was still opening when
// close was called.
func (p *pool) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		p.closeErr = p.sqlDB.Close()
	}
	return p.closeClock()
}

func (p *pool) release() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.borrowers--
	return p.closeClock()
}

// closeClock requires mu. Keep the clock if closing the pool failed, since
// a connection may still be using it.
func (p *pool) closeClock() error {
	if p.closed && p.borrowers == 0 && p.closeErr == nil && p.clock != nil {
		p.closeErr = p.clock.Unregister()
	}
	return p.closeErr
}

// poolStats returns the pool statistics.
func (p *pool) poolStats() *PoolStats {
	s := p.sqlDB.Stats()
	return &PoolStats{
		MaxOpenConnections: s.MaxOpenConnections,
		OpenConnections:    s.OpenConnections,
		InUse:              s.InUse,
		Idle:               s.Idle,
		WaitCount:          s.WaitCount,
		WaitDuration:       s.WaitDuration,
		MaxIdleClosed:      s.MaxIdleClosed,
		MaxIdleTimeClosed:  s.MaxIdleTimeClosed,
		MaxLifetimeClosed:  s.MaxLifetimeClosed,
	}
}

// busyTimeout returns the busy timeout of a connection from the pool.
func (p *pool) busyTimeout() (int, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	return conn.BusyTimeout()
}

// internalPragma borrows a connection for one maintenance PRAGMA.
func (p *pool) internalPragma(name, value string) ([]string, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.internalPragma(name, value)
}

// pragmas reads the named pragmas on one connection from the pool.
func (p *pool) pragmas(names []string) (map[string]string, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.pragmas(names)
}

// inTransaction returns whether a connection from the pool has a
// transaction open.
func (p *pool) inTransaction() (bool, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return false, err
	}
	defer conn.Close()
	return conn.InTransaction()
}

// writer is the source of the one read-write connection. It serializes
// writes by holding its pool to a single connection, and it is the
// connection that creates the WAL, checkpoints, and runs every statement
// that changes the database.
//
// The connection is opened with a clock which belongs to this writer alone,
// so the time SQLite sees as the current time on the connection can be set.
// No other connection to the database sees that time.
type writer struct {
	pool
}

// openWriter opens the read-write side of the database at path. After it
// returns the SQLite file exists and, if WAL mode was requested, so do the
// WAL files.
func openWriter(cfg *ConnConfig, path string, wal bool, logger *log.Logger) (retW *writer, retErr error) {
	clock, err := registerClockVFS()
	if err != nil {
		return nil, err
	}
	dsn := MakeDSN(path, clock.Name(), ModeReadWrite, cfg.ForeignKeys, wal)
	w := &writer{newPool(cfg, dsn, logger, clock, &writerPragmas)}
	w.sqlDB.SetMaxOpenConns(1) // Serialize writes on a single connection.
	defer func() {
		if retErr != nil {
			w.close()
		}
	}()

	if err := w.sqlDB.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping on-disk database: %s", err.Error())
	}
	if wal && !fsutil.FileExists(WALPath(path)) {
		if err := w.createWAL(); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// createWAL forces creation of the WAL files so any external read-only
// connections can read the database. See
// https://www.sqlite.org/draft/wal.html, section 5. It all takes place on
// the same connection.
func (w *writer) createWAL() error {
	conn, err := w.acquire(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.exec(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	if err := conn.exec(context.Background(), "ROLLBACK"); err != nil {
		return err
	}
	meta, err := conn.Checkpoint(CheckpointTruncate)
	if err != nil {
		return err
	}
	if !meta.Success() {
		return fmt.Errorf("failed to completely checkpoint WAL at open (%s)", meta)
	}
	return nil
}

// readerPool is the source of read-only connections. Readers run alongside
// the writer, so the pool may hold any number of them.
type readerPool struct {
	pool
}

// openReaderPool opens the read-only side of the database at path. No
// connection is made until one is acquired.
func openReaderPool(cfg *ConnConfig, path string, wal bool, logger *log.Logger) *readerPool {
	dsn := MakeDSN(path, NoVFS, ModeReadOnly, cfg.ForeignKeys, wal)
	p := &readerPool{newPool(cfg, dsn, logger, nil, &readerPragmas)}
	p.sqlDB.SetConnMaxIdleTime(30 * time.Second)
	return p
}

// setMaxConns sets the maximum number of read-only connections. See
// https://pkg.go.dev/database/sql#DB.SetMaxOpenConns for full details.
func (p *readerPool) setMaxConns(n int) {
	p.sqlDB.SetMaxOpenConns(n)
}

// pinnedReader provides a single read-only connection with its own clock
// and seedable random functions. Only one borrower can set its time at once.
type pinnedReader struct {
	pool
}

// openPinnedReader opens a dedicated reader using a copy of the reader policy.
func openPinnedReader(cfg ConnConfig, path string, wal bool, logger *log.Logger) (*pinnedReader, error) {
	clock, err := registerClockVFS()
	if err != nil {
		return nil, err
	}
	cfg.SeededRandom = true
	dsn := MakeDSN(path, clock.Name(), ModeReadOnly, cfg.ForeignKeys, wal)
	r := &pinnedReader{newPool(&cfg, dsn, logger, clock, &readerPragmas)}
	r.sqlDB.SetMaxOpenConns(1)
	if err := r.sqlDB.Ping(); err != nil {
		r.close()
		return nil, fmt.Errorf("failed to open pinned reader: %w", err)
	}
	return r, nil
}
