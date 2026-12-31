package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/rqlite/go-sqlite3"
)

// Test_PragmaPolicy_Custom verifies that a connection enforces its pool's
// policy and restores it after temporarily allowing a maintenance write.
func Test_PragmaPolicy_Custom(t *testing.T) {
	policy := &sqlite3.PragmaPolicy{
		ReadOnly:   []string{"user_version"},
		FullAccess: []string{"cache_size"},
	}
	p := newPool(&ConnConfig{}, ":memory:", nil, nil, policy)
	defer p.close()
	ctx := context.Background()
	conn, err := p.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.exec(ctx, "PRAGMA cache_size=123"); err != nil {
		t.Fatal(err)
	}
	// Maintenance can set user_version even though client SQL can only read it.
	if _, err := conn.internalPragma("user_version", "7"); err != nil {
		t.Fatal(err)
	}
	// Only maintenance can access a PRAGMA absent from the policy.
	if _, err := conn.internalPragma("application_id", "42"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"PRAGMA user_version=8", "PRAGMA user_version(8)", "PRAGMA application_id"} {
		var se sqlite3.Error
		if err := conn.exec(ctx, stmt); !errors.As(err, &se) || se.Code != sqlite3.ErrAuth {
			t.Errorf("expected SQLITE_AUTH for %s, got %v", stmt, err)
		}
	}
	values, err := conn.pragmas([]string{"cache_size", "user_version"})
	if err != nil {
		t.Fatal(err)
	}
	if values["cache_size"] != "123" || values["user_version"] != "7" {
		t.Fatalf("unexpected PRAGMA values: %v", values)
	}
}

// Test_BlockedPragmaError verifies that the error names only the denied
// PRAGMA in a batch and preserves SQLite's authorization codes.
func Test_BlockedPragmaError(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	for _, tt := range []struct {
		sql    string
		errExp string
	}{
		{
			sql:    "PRAGMA cache_size; PRAGMA cache_size=5; SELECT 1",
			errExp: "PRAGMA cache_size=5 is blocked by rqlite because it can cause undefined behavior",
		},
		{
			sql:    `SELECT '; PRAGMA ignored'; /* comment */ EXPLAIN QUERY PLAN pragma main."Cache_Size"(-5) -- comment`,
			errExp: `PRAGMA main."Cache_Size"(-5) is blocked by rqlite because it can cause undefined behavior`,
		},
		{
			sql:    "PRAGMA user_version=7; PRAGMA unknown('a;b'); PRAGMA cache_size=5",
			errExp: "PRAGMA unknown('a;b') is blocked by rqlite because it can cause undefined behavior",
		},
		{
			sql:    "PRAGMA cache_size; ATTACH 'other.db' AS other; PRAGMA cache_size=5",
			errExp: "not authorized",
		},
	} {
		results, err := db.ExecuteStringStmt(tt.sql)
		if err != nil || len(results) != 1 {
			t.Fatalf("%s: got %v, %v", tt.sql, results, err)
		}
		result := results[0].GetE()
		detail := result.GetErrorV2()
		if result.GetError() != tt.errExp || detail.GetMessage() != tt.errExp {
			t.Errorf("%s: expected %q, got %s", tt.sql, tt.errExp, asJSON(results))
		}
		if codes := detail.GetSqlite(); codes.GetCode() != int32(sqlite3.ErrAuth) || codes.GetExtendedCode() != int32(sqlite3.ErrAuth) {
			t.Errorf("%s: expected SQLITE_AUTH, got %v", tt.sql, codes)
		}
	}
}

// Test_PragmaPolicy_Reader verifies that a new reader enforces the policy
// for table-valued functions and for later statements in the same SQL string.
func Test_PragmaPolicy_Reader(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	first, err := db.AcquireReader(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	for _, stmt := range []string{
		`SELECT 1; PRAGMA main."CaChE_sIzE" = 5`,
		"EXPLAIN PRAGMA busy_timeout",
	} {
		rows := mustQuery(db, stmt)
		if len(rows) != 1 || rows[0].GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
			t.Errorf("expected SQLITE_AUTH for %s, got %s", stmt, asJSON(rows))
		}
	}
}

// Test_PragmaPolicy_Maintenance verifies that both successful and failed
// maintenance leave the original restrictions in effect on the same connection.
func Test_PragmaPolicy_Maintenance(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	ctx := context.Background()
	w, err := db.AcquireWriter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetBusyTimeout(123); err != nil {
		t.Fatal(err)
	}
	var se sqlite3.Error
	if err := w.exec(ctx, "PRAGMA busy_timeout=0"); !errors.As(err, &se) || se.Code != sqlite3.ErrAuth {
		t.Fatalf("writer could change busy_timeout after maintenance: %v", err)
	}
	if err := w.exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	// SQLite rejects synchronous changes during a transaction.
	if err := w.SetSynchronousMode(SynchronousNormal); err == nil {
		t.Fatal("expected synchronous change to fail")
	}
	if err := w.exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err := w.exec(ctx, "PRAGMA synchronous=NORMAL"); !errors.As(err, &se) || se.Code != sqlite3.ErrAuth {
		t.Fatalf("writer could change synchronous after failed maintenance: %v", err)
	}
	r, err := db.AcquireReader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.BusyTimeout(); err != nil {
		t.Fatal(err)
	}
	if err := r.exec(ctx, "PRAGMA busy_timeout"); !errors.As(err, &se) || se.Code != sqlite3.ErrAuth {
		t.Fatalf("reader could inspect busy_timeout after maintenance: %v", err)
	}
}

// Test_PragmaPolicy_IntegrityCheck verifies that rqlite can check virtual
// tables without granting integrity checks to client queries.
func Test_PragmaPolicy_IntegrityCheck(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, "CREATE VIRTUAL TABLE docs USING fts5(body)")
	mustExecute(db, "INSERT INTO docs VALUES ('hello')")
	for _, mode := range []IntegrityCheckMode{IntegrityCheckQuick, IntegrityCheckFull} {
		result, err := db.IntegrityCheck(mode, 1)
		if err != nil || !result.OK {
			t.Fatalf("internal integrity check: %v, %v", result, err)
		}
	}
	for _, stmt := range []string{"PRAGMA quick_check", "PRAGMA integrity_check"} {
		rows := mustQuery(db, stmt)
		if len(rows) != 1 || rows[0].GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
			t.Fatalf("expected SQLITE_AUTH for %s, got %s", stmt, asJSON(rows))
		}
	}
}

// Test_PragmaPolicy_RestoreFailure verifies that a connection whose client
// policy cannot be restored is discarded before any more SQL can run.
func Test_PragmaPolicy_RestoreFailure(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	ctx := context.Background()
	w, err := db.AcquireWriter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	// A name in both lists makes registration fail.
	w.pragmaPolicy = &sqlite3.PragmaPolicy{FullAccess: []string{"busy_timeout"}, ReadOnly: []string{"busy_timeout"}}
	if err := w.SetBusyTimeout(123); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("expected a discarded connection, got %v", err)
	}
	if err := w.exec(ctx, "PRAGMA busy_timeout=0"); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("expected a closed connection, got %v", err)
	}
	results, err := db.ExecuteStringStmt("PRAGMA busy_timeout=0")
	if err != nil || len(results) != 1 || results[0].GetE().GetErrorV2().GetSqlite().GetCode() != int32(sqlite3.ErrAuth) {
		t.Fatalf("expected SQLITE_AUTH on replacement writer, got %v, %v", results, err)
	}
}
