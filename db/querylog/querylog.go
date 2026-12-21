package querylog

import (
	"log"
	"os"
	"sync"
	"time"

	"github.com/rqlite/go-sqlite3"
)

// QueryLogger logs SQL statements and their durations using SQLite trace_v2.
// Safe for concurrent use.
//
// SQLite says when a statement starts and when it ends, but the duration is
// measured here. SQLite measures it using the time it sees as the current
// time, and that time may be pinned, in which case it does not advance while
// the statement runs.
type QueryLogger struct {
	logger        *log.Logger
	minDuration   time.Duration
	noExpandedSQL bool
	now           func() time.Time

	mu      sync.Mutex
	pending map[traceKey]pendingStmt
}

// pendingStmt is a statement which has started but not yet ended.
type pendingStmt struct {
	sql   string
	start time.Time
}

// New creates a QueryLogger from cfg.
func New(cfg *Config) *QueryLogger {
	return newWithLogger(cfg, log.New(os.Stderr, "[db-query] ", log.LstdFlags))
}

// Close is a no-op placeholder reserved for when file-based log output
// is added. Callers should defer ql.Close() for forward compatibility.
func (ql *QueryLogger) Close() error {
	return nil
}

// TraceHook is the SQLite trace callback. It handles STMT and PROFILE
// events and ignores all others. It is safe for concurrent use.
func (ql *QueryLogger) TraceHook(info sqlite3.TraceInfo) int {
	if ql.logger == nil {
		return 0
	}

	switch info.EventCode {
	case sqlite3.TraceStmt:
		var sqlText string
		if !ql.noExpandedSQL && info.ExpandedSQL != "" {
			sqlText = info.ExpandedSQL
		} else {
			sqlText = info.StmtOrTrigger
		}
		if sqlText == "" {
			return 0
		}

		key := traceKey{ConnHandle: info.ConnHandle, StmtHandle: info.StmtHandle}
		ql.mu.Lock()
		// Trigger subprograms emit more STMT events with the outer
		// statement's handle. Keep its SQL and original start time until
		// PROFILE reports that the whole statement has finished.
		if _, pending := ql.pending[key]; !pending {
			ql.pending[key] = pendingStmt{sql: sqlText, start: ql.now()}
		}
		ql.mu.Unlock()

	case sqlite3.TraceProfile:
		key := traceKey{ConnHandle: info.ConnHandle, StmtHandle: info.StmtHandle}

		ql.mu.Lock()
		stmt, ok := ql.pending[key]
		if ok {
			delete(ql.pending, key)
		}
		ql.mu.Unlock()

		if !ok {
			ql.logger.Printf("PROFILE event without preceding STMT (conn=0x%x, stmt=0x%x)",
				info.ConnHandle, info.StmtHandle)
			return 0
		}

		dur := ql.now().Sub(stmt.start)
		if dur < ql.minDuration {
			return 0
		}

		ql.logger.Printf("%s (%s)", stmt.sql, dur)
	}

	return 0
}

// newWithLogger creates a QueryLogger from cfg using the supplied logger.
// Passing a nil logger is a supported state: TraceHook becomes a no-op,
// which is useful in tests that only verify non-interference.
// This constructor is intentionally unexported so same-package tests can
// capture log output without adding a public test-only API.
func newWithLogger(cfg *Config, l *log.Logger) *QueryLogger {
	var minDur time.Duration
	var noExpanded bool
	if cfg != nil {
		if cfg.MinDuration != nil {
			minDur = *cfg.MinDuration
		}
		noExpanded = cfg.NoExpandedSQL
	}
	return &QueryLogger{
		logger:        l,
		minDuration:   minDur,
		noExpandedSQL: noExpanded,
		now:           time.Now,
		pending:       make(map[traceKey]pendingStmt),
	}
}

// traceKey identifies an in-flight statement by connection and statement handle.
// Both handles are needed since statement handles can be reused across connections.
type traceKey struct {
	ConnHandle uintptr
	StmtHandle uintptr
}
