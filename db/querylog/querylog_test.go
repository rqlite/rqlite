package querylog

import (
	"bytes"
	"database/sql/driver"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/go-sqlite3"
)

// --- Construction and lifecycle ---

func Test_QueryLogger_New(t *testing.T) {
	ql := New(DefaultConfig())
	if ql == nil {
		t.Fatal("expected QueryLogger to be created, got nil")
	}
	if ql.pending == nil {
		t.Fatal("expected pending map to be initialized")
	}
}

// Test_QueryLogger_NilLogger verifies that a nil logger is a supported
// runtime state: TraceHook must not panic when no log destination is set.
// This tests the QueryLogger runtime contract, not Config.
func Test_QueryLogger_NilLogger(t *testing.T) {
	ql := newWithLogger(DefaultConfig(), nil)

	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:     sqlite3.TraceStmt,
		ConnHandle:    0x1,
		StmtHandle:    0x2,
		StmtOrTrigger: "SELECT 1",
	})
	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:  sqlite3.TraceProfile,
		ConnHandle: 0x1,
		StmtHandle: 0x2,
	})
	// No panic == pass.
}

func Test_QueryLogger_Close(t *testing.T) {
	ql := New(DefaultConfig())
	if err := ql.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}
}

// --- Trace behaviour ---

// fakeClock is a clock which moves only when it is told to.
type fakeClock struct {
	t time.Time
}

func (c *fakeClock) now() time.Time {
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.t = c.t.Add(d)
}

// useFakeClock makes ql measure durations with a clock the test controls.
func useFakeClock(ql *QueryLogger) *fakeClock {
	clk := &fakeClock{t: time.Unix(1000000000, 0)}
	ql.now = clk.now
	return clk
}

func Test_QueryLogger_StmtThenProfile(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero, NoExpandedSQL: false}, logger)
	clk := useFakeClock(ql)

	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:     sqlite3.TraceStmt,
		ConnHandle:    0x100,
		StmtHandle:    0x200,
		StmtOrTrigger: "INSERT INTO t VALUES (?)",
		ExpandedSQL:   "INSERT INTO t VALUES ('alice')",
	})
	if buf.Len() != 0 {
		t.Fatalf("expected no output after STMT, got: %s", buf.String())
	}

	// The duration logged is the time which passed between the two events.
	// The duration SQLite reports is not used, as it is zero whenever the
	// time SQLite sees as the current time is pinned.
	clk.advance(30 * time.Millisecond)
	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:      sqlite3.TraceProfile,
		ConnHandle:     0x100,
		StmtHandle:     0x200,
		RunTimeNanosec: 0,
	})

	output := buf.String()
	if !strings.Contains(output, "INSERT INTO t VALUES ('alice')") {
		t.Fatalf("expected log to contain expanded SQL, got: %s", output)
	}
	if !strings.Contains(output, "(30ms)") {
		t.Fatalf("expected log to contain [30ms], got: %s", output)
	}
}

func Test_QueryLogger_ProfileWithoutStmt(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	ql := newWithLogger(DefaultConfig(), logger)

	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:  sqlite3.TraceProfile,
		ConnHandle: 0x100,
		StmtHandle: 0x200,
	})

	if !strings.Contains(buf.String(), "PROFILE event without preceding STMT") {
		t.Fatalf("expected warning log for orphan PROFILE, got: %s", buf.String())
	}
}

func Test_QueryLogger_TriggerDuration(t *testing.T) {
	for _, noExpanded := range []bool{false, true} {
		t.Run(fmt.Sprintf("noExpanded=%t", noExpanded), func(t *testing.T) {
			var buf bytes.Buffer
			threshold := 50 * time.Millisecond
			ql := newWithLogger(&Config{MinDuration: &threshold, NoExpandedSQL: noExpanded}, log.New(&buf, "", 0))
			clk := useFakeClock(ql)
			drv := &sqlite3.SQLiteDriver{}
			conn, err := drv.Open(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			sc := conn.(*sqlite3.SQLiteConn)
			if _, err := sc.Exec(`CREATE TABLE foo (id INTEGER); CREATE TABLE bar (id INTEGER);
				CREATE TRIGGER tr AFTER INSERT ON foo BEGIN INSERT INTO bar VALUES (NEW.id); END`, nil); err != nil {
				t.Fatal(err)
			}
			triggers := 0
			if err := sc.SetTrace(&sqlite3.TraceConfig{
				EventMask:       sqlite3.TraceStmt | sqlite3.TraceProfile,
				WantExpandedSQL: true,
				Callback: func(info sqlite3.TraceInfo) int {
					if info.EventCode == sqlite3.TraceStmt && strings.HasPrefix(info.StmtOrTrigger, "--") {
						if triggers == 0 {
							clk.advance(90 * time.Millisecond)
						}
						triggers++
					}
					if info.EventCode == sqlite3.TraceProfile {
						clk.advance(10 * time.Millisecond)
					}
					return ql.TraceHook(info)
				},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := sc.Exec("INSERT INTO foo VALUES (?)", []driver.Value{int64(1)}); err != nil {
				t.Fatal(err)
			}
			if triggers == 0 {
				t.Fatal("no trigger events observed")
			}
			exp := "INSERT INTO foo VALUES (1) (100ms)\n"
			if noExpanded {
				exp = "INSERT INTO foo VALUES (?) (100ms)\n"
			}
			if got := buf.String(); got != exp {
				t.Fatalf("expected outer statement and full duration %q, got %q", exp, got)
			}
			if len(ql.pending) != 0 {
				t.Fatal("statement still pending after PROFILE")
			}
		})
	}
}

func Test_QueryLogger_FallbackToStmtOrTrigger(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)
	useFakeClock(ql)

	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:     sqlite3.TraceStmt,
		ConnHandle:    0x1,
		StmtHandle:    0x2,
		StmtOrTrigger: "PRAGMA journal_mode",
		ExpandedSQL:   "",
	})
	ql.TraceHook(sqlite3.TraceInfo{
		EventCode:  sqlite3.TraceProfile,
		ConnHandle: 0x1,
		StmtHandle: 0x2,
	})

	output := buf.String()
	if !strings.Contains(output, "PRAGMA journal_mode") {
		t.Fatalf("expected log to contain StmtOrTrigger text, got: %s", output)
	}
	if !strings.Contains(output, "(0s)") {
		t.Fatalf("expected (0s) for zero-duration, got: %s", output)
	}
}

func Test_QueryLogger_MultipleConnections(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0xA, StmtHandle: 0x1, StmtOrTrigger: "SELECT 'conn_a'", ExpandedSQL: "SELECT 'conn_a'"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0xB, StmtHandle: 0x1, StmtOrTrigger: "SELECT 'conn_b'", ExpandedSQL: "SELECT 'conn_b'"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0xB, StmtHandle: 0x1})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0xA, StmtHandle: 0x1})

	output := buf.String()
	if !strings.Contains(output, "SELECT 'conn_b'") {
		t.Fatalf("expected conn_b SQL in log, got: %s", output)
	}
	if !strings.Contains(output, "SELECT 'conn_a'") {
		t.Fatalf("expected conn_a SQL in log, got: %s", output)
	}
}

func Test_QueryLogger_HandleReuse(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x99, StmtOrTrigger: "INSERT INTO t VALUES (1)", ExpandedSQL: "INSERT INTO t VALUES (1)"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x99})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x99, StmtOrTrigger: "DELETE FROM t WHERE id = 1", ExpandedSQL: "DELETE FROM t WHERE id = 1"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x99})

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 log lines, got %d: %s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "INSERT INTO t VALUES (1)") {
		t.Fatalf("first line should be INSERT, got: %s", lines[0])
	}
	if !strings.Contains(lines[1], "DELETE FROM t WHERE id = 1") {
		t.Fatalf("second line should be DELETE, got: %s", lines[1])
	}
}

func Test_QueryLogger_EmptySQL(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, StmtOrTrigger: "", ExpandedSQL: ""})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	if !strings.Contains(buf.String(), "PROFILE event without preceding STMT") {
		t.Fatalf("expected warning for orphan PROFILE after empty SQL, got: %s", buf.String())
	}
}

func Test_QueryLogger_IgnoresOtherEvents(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	ql := newWithLogger(DefaultConfig(), logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceRow, ConnHandle: 0x1, StmtHandle: 0x2})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceClose, ConnHandle: 0x1})

	if buf.Len() != 0 {
		t.Fatalf("expected no output for ROW/CLOSE events, got: %s", buf.String())
	}
}

func Test_QueryLogger_ConcurrentAccess(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)

	const numGoroutines = 10
	const numOps = 50

	var wg sync.WaitGroup
	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(connID int) {
			defer wg.Done()
			for i := 0; i < numOps; i++ {
				conn := uintptr(connID)
				stmt := uintptr(i)
				sql := fmt.Sprintf("SELECT %d FROM conn_%d", i, connID)
				ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: conn, StmtHandle: stmt, StmtOrTrigger: sql, ExpandedSQL: sql})
				ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: conn, StmtHandle: stmt})
			}
		}(g)
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != numGoroutines*numOps {
		t.Fatalf("expected %d log lines, got %d", numGoroutines*numOps, len(lines))
	}

	ql.mu.Lock()
	remaining := len(ql.pending)
	ql.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected empty pending map, got %d entries", remaining)
	}
}

// --- MinDuration filtering ---

func Test_QueryLogger_MinDuration_BelowThreshold(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	d := 10 * time.Millisecond
	ql := newWithLogger(&Config{MinDuration: &d}, logger)
	clk := useFakeClock(ql)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, ExpandedSQL: "SELECT 1"})
	clk.advance(5 * time.Millisecond)
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	if buf.Len() != 0 {
		t.Fatalf("expected no output for query below threshold, got: %s", buf.String())
	}

	ql.mu.Lock()
	remaining := len(ql.pending)
	ql.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected empty pending map after filtered query, got %d entries", remaining)
	}
}

func Test_QueryLogger_MinDuration_AtThreshold(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	d := 10 * time.Millisecond
	ql := newWithLogger(&Config{MinDuration: &d}, logger)
	clk := useFakeClock(ql)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, ExpandedSQL: "SELECT 'at_threshold'"})
	clk.advance(10 * time.Millisecond)
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	if !strings.Contains(buf.String(), "SELECT 'at_threshold'") {
		t.Fatalf("expected query at threshold to be logged, got: %s", buf.String())
	}
}

func Test_QueryLogger_MinDuration_AboveThreshold(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	d := 10 * time.Millisecond
	ql := newWithLogger(&Config{MinDuration: &d}, logger)
	clk := useFakeClock(ql)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, ExpandedSQL: "SELECT 'above_threshold'"})
	clk.advance(50 * time.Millisecond)
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	output := buf.String()
	if !strings.Contains(output, "SELECT 'above_threshold'") {
		t.Fatalf("expected query above threshold to be logged, got: %s", output)
	}
	if !strings.Contains(output, "(50ms)") {
		t.Fatalf("expected (50ms) in output, got: %s", output)
	}
}

func Test_QueryLogger_MinDuration_Zero_LogsEverything(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, ExpandedSQL: "SELECT 'zero_threshold'"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	if !strings.Contains(buf.String(), "SELECT 'zero_threshold'") {
		t.Fatalf("expected zero-threshold query to be logged, got: %s", buf.String())
	}
}

func Test_QueryLogger_MinDuration_PendingCleanedOnFilter(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	d := time.Second
	ql := newWithLogger(&Config{MinDuration: &d}, logger)
	clk := useFakeClock(ql)

	for i := uintptr(1); i <= 3; i++ {
		ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: i, ExpandedSQL: fmt.Sprintf("SELECT %d", i)})
		clk.advance(time.Millisecond)
		ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: i})
	}

	if buf.Len() != 0 {
		t.Fatalf("expected no output for all-filtered queries, got: %s", buf.String())
	}

	ql.mu.Lock()
	remaining := len(ql.pending)
	ql.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected empty pending map, got %d leaked entries", remaining)
	}
}

// --- NoExpandedSQL selection ---

func Test_QueryLogger_NoExpandedSQL_False_UsesExpanded(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero, NoExpandedSQL: false}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, StmtOrTrigger: "INSERT INTO t VALUES (?)", ExpandedSQL: "INSERT INTO t VALUES ('expanded')"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	output := buf.String()
	if !strings.Contains(output, "INSERT INTO t VALUES ('expanded')") {
		t.Fatalf("expected expanded SQL in output, got: %s", output)
	}
	if strings.Contains(output, "INSERT INTO t VALUES (?)") {
		t.Fatalf("should not see unexpanded SQL when NoExpandedSQL=false, got: %s", output)
	}
}

func Test_QueryLogger_NoExpandedSQL_True_UsesOriginal(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero, NoExpandedSQL: true}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, StmtOrTrigger: "INSERT INTO t VALUES (?)", ExpandedSQL: "INSERT INTO t VALUES ('expanded')"})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	output := buf.String()
	if !strings.Contains(output, "INSERT INTO t VALUES (?)") {
		t.Fatalf("expected original SQL when NoExpandedSQL=true, got: %s", output)
	}
	if strings.Contains(output, "'expanded'") {
		t.Fatalf("should not see expanded SQL when NoExpandedSQL=true, got: %s", output)
	}
}

func Test_QueryLogger_NoExpandedSQL_False_FallbackWhenUnavailable(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New(&buf, "", 0)
	zero := time.Duration(0)
	ql := newWithLogger(&Config{MinDuration: &zero, NoExpandedSQL: false}, logger)

	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceStmt, ConnHandle: 0x1, StmtHandle: 0x2, StmtOrTrigger: "PRAGMA journal_mode", ExpandedSQL: ""})
	ql.TraceHook(sqlite3.TraceInfo{EventCode: sqlite3.TraceProfile, ConnHandle: 0x1, StmtHandle: 0x2})

	if !strings.Contains(buf.String(), "PRAGMA journal_mode") {
		t.Fatalf("expected fallback to StmtOrTrigger, got: %s", buf.String())
	}
}
