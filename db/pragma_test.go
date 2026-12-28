package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/rqlite/go-sqlite3"
)

// Test_PragmaPolicy verifies that each connection role allows the intended
// bare and argument forms and rejects unknown PRAGMAs with SQLITE_AUTH.
func Test_PragmaPolicy(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, "CREATE TABLE t (id INTEGER PRIMARY KEY)")

	type permission struct {
		allowBare    bool
		allowWithArg bool
	}
	denied := permission{}
	readOnly := permission{allowBare: true}
	fullAccess := permission{allowBare: true, allowWithArg: true}

	tests := []struct {
		writer permission
		reader permission
		arg    string
		names  string
	}{
		{
			writer: fullAccess,
			reader: fullAccess,
			arg:    "'t'",
			names: `foreign_key_check foreign_key_list index_info index_list index_xinfo
				table_info table_list table_xinfo`,
		},
		{
			writer: fullAccess,
			reader: readOnly,
			arg:    "1",
			names:  "application_id foreign_keys user_version",
		},
		{
			writer: fullAccess,
			reader: denied,
			arg:    "1",
			names:  "analysis_limit defer_foreign_keys incremental_vacuum integrity_check quick_check",
		},
		{
			writer: readOnly,
			reader: readOnly,
			arg:    "1",
			names: `data_version encoding full_column_names function_list ignore_check_constraints
				journal_mode module_list page_count page_size pragma_list query_only read_uncommitted
				recursive_triggers schema_version short_column_names synchronous wal_autocheckpoint`,
		},
		{
			writer: readOnly,
			reader: denied,
			arg:    "1",
			names: `auto_vacuum automatic_index busy_timeout cache_size cache_spill cell_size_check
				checkpoint_fullfsync collation_list compile_options count_changes freelist_count
				fullfsync journal_size_limit legacy_alter_table locking_mode max_page_count
				mmap_size secure_delete temp_store threads trusted_schema`,
		},
		{
			writer: readOnly,
			reader: denied,
			arg:    "-1", // Avoid lowering a process-wide limit if the policy regresses.
			names:  "hard_heap_limit soft_heap_limit",
		},
		{
			writer: denied,
			reader: denied,
			arg:    "1",
			names: `case_sensitive_like data_store_directory database_list default_cache_size
				empty_result_callbacks legacy_file_format optimize parser_trace reverse_unordered_selects
				shrink_memory stats temp_store_directory vdbe_addoptrace vdbe_debug vdbe_listing
				vdbe_trace wal_checkpoint writable_schema unknown_pragma`,
		},
	}
	for _, tc := range tests {
		for _, name := range strings.Fields(tc.names) {
			t.Run(name, func(t *testing.T) {
				stmt := "PRAGMA main." + name
				checkPragmaAccess(t, db, stmt, tc.writer.allowBare, tc.reader.allowBare)
				checkPragmaAccess(t, db, stmt+"="+tc.arg, tc.writer.allowWithArg, tc.reader.allowWithArg)
				checkPragmaAccess(t, db, stmt+"("+tc.arg+")", tc.writer.allowWithArg, tc.reader.allowWithArg)
			})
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
		"SELECT * FROM pragma_compile_options",
		"SELECT * FROM pragma_database_list",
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

func checkPragmaAccess(t *testing.T, db *DB, stmt string, writerAllowed, readerAllowed bool) {
	t.Helper()
	results, err := db.ExecuteStringStmt(stmt)
	if err != nil || len(results) != 1 {
		t.Fatalf("execute %s: %v, %v", stmt, results, err)
	}
	e := results[0].GetE()
	checkPragmaResult(t, "writer", stmt, writerAllowed, e.GetError(), e.GetErrorV2().GetSqlite().GetCode())

	rows, err := db.QueryStringStmt(stmt)
	if err != nil || len(rows) != 1 {
		t.Fatalf("query %s: %v, %v", stmt, rows, err)
	}
	q := rows[0]
	checkPragmaResult(t, "reader", stmt, readerAllowed, q.Error, q.GetErrorV2().GetSqlite().GetCode())
}

func checkPragmaResult(t *testing.T, role, stmt string, allowed bool, msg string, code int32) {
	t.Helper()
	if allowed {
		if msg != "" {
			t.Errorf("%s: unexpected error for %s: %s", role, stmt, msg)
		}
		return
	}
	if code != int32(sqlite3.ErrAuth) {
		t.Errorf("%s: expected SQLITE_AUTH for %s, got %q (%d)", role, stmt, msg, code)
	}
}
