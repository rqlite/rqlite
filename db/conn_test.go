package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/rqlite/go-sqlite3"
	command "github.com/rqlite/rqlite/v10/command/proto"
)

// Test_InternalPragma_FailedSetting verifies that a rejected synchronous
// mode change leaves the same connection usable with its settings intact.
func Test_InternalPragma_FailedSetting(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	ctx := context.Background()
	conn, err := db.AcquireWriter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.SetBusyTimeout(123); err != nil {
		t.Fatal(err)
	}
	before, err := conn.SynchronousMode()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	// SQLite forbids changes to synchronous inside a transaction.
	if err := conn.SetSynchronousMode(SynchronousNormal); err == nil {
		t.Error("expected synchronous change to fail")
	}
	if err := conn.exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if got, err := conn.SynchronousMode(); err != nil || got != before {
		t.Errorf("synchronous = %d, %v, want %d", got, err, before)
	}
	if got, err := conn.BusyTimeout(); err != nil || got != 123 {
		t.Errorf("busy timeout = %d, %v, want 123", got, err)
	}
}

func Test_Conn_QueryTimeout(t *testing.T) {
	for _, api := range []string{"query", "request"} {
		for _, transaction := range []bool{false, true} {
			for _, requestDeadline := range []bool{false, true} {
				name := fmt.Sprintf("%s/transaction=%t/requestDeadline=%t", api, transaction, requestDeadline)
				t.Run(name, func(t *testing.T) {
					db, err := Open(filepath.Join(t.TempDir(), "test.db"), false, true)
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()

					acquire := db.AcquireReader
					if api == "request" {
						acquire = db.AcquireWriter
					}
					conn, err := acquire(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()

					requestTimeout, parentTimeout := 2*time.Second, 20*time.Millisecond
					if requestDeadline {
						requestTimeout, parentTimeout = parentTimeout, requestTimeout
					}
					ctx, cancel := context.WithTimeout(context.Background(), parentTimeout)
					defer cancel()
					req := &command.Request{
						Transaction: transaction,
						DbTimeout:   int64(requestTimeout),
						Statements: []*command.Statement{
							{Sql: "SELECT 1", ForceStall: true},
						},
					}

					start := time.Now()
					var rows []*command.QueryRows
					if api == "query" {
						rows, err = conn.Query(ctx, req, false)
					} else {
						var results []*command.ExecuteQueryResponse
						results, err = conn.Request(ctx, req, false)
						for _, result := range results {
							rows = append(rows, result.GetQ())
						}
					}
					// A timed-out transaction may already have been rolled back by
					// database/sql when the API attempts to commit or roll it back.
					if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, sql.ErrTxDone) {
						t.Fatalf("unexpected error: %v", err)
					}
					if len(rows) != 1 || rows[0].GetError() != ErrQueryTimeout.Error() {
						t.Fatalf("expected query timeout, got rows=%v, err=%v", rows, err)
					}
					if elapsed := time.Since(start); elapsed >= time.Second {
						t.Fatalf("query did not honor the earlier deadline: elapsed %s", elapsed)
					}
					if requestDeadline && ctx.Err() != nil {
						t.Fatal("query waited for the parent deadline instead of the request timeout")
					}
				})
			}
		}
	}
}

// Test_Conn_TimeoutStopsLaterWrites verifies that a statement cannot commit
// after an earlier statement has exhausted the request's time budget.
func Test_Conn_TimeoutStopsLaterWrites(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		t.Run(api, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "test.db"), false, true)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
			conn, err := db.AcquireWriter(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			// Once the first statement consumes the request's time budget, the
			// second statement must not receive a fresh timeout and commit a write.
			run := conn.Execute
			if api == "request" {
				run = conn.Request
			}
			results, err := run(ctx, &command.Request{
				DbTimeout: int64(20 * time.Millisecond),
				Statements: []*command.Statement{
					{Sql: "SELECT 1", ForceQuery: true, ForceStall: true},
					{Sql: "INSERT INTO foo VALUES (1)"},
				},
			}, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 2 || results[1].GetE().GetError() != ErrExecuteTimeout.Error() {
				t.Fatalf("expected later write to time out, got %v", results)
			}
			rows := mustQuery(db, "SELECT COUNT(*) FROM foo")
			if got := rows[0].Values[0].Parameters[0].GetI(); got != 0 {
				t.Fatalf("write committed after request timeout: row count %d", got)
			}
		})
	}
}

// Test_Conn_RollbackAfterCancellation verifies that RollbackOnError ends an
// explicit transaction even when the caller has canceled the request.
func Test_Conn_RollbackAfterCancellation(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	conn, err := db.AcquireWriter(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.exec(t.Context(), "BEGIN"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	results, err := conn.Execute(ctx, &command.Request{
		DbTimeout:       int64(time.Second),
		RollbackOnError: true,
		Statements:      []*command.Statement{{Sql: "CREATE TABLE foo (id INTEGER)"}},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].GetE().GetError() != context.Canceled.Error() {
		t.Fatalf("expected a canceled statement, got %v", results)
	}
	if open, err := conn.InTransaction(); err != nil || open {
		t.Fatalf("expected transaction to be rolled back, open=%t, err=%v", open, err)
	}
}

// Test_Conn_ReturningParameters verifies that RETURNING binds named parameters
// and reports a duplicate key as a write error on both execution paths.
func Test_Conn_ReturningParameters(t *testing.T) {
	for _, api := range []string{"execute", "request"} {
		for _, force := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/force=%t", api, force), func(t *testing.T) {
				db, _ := mustCreateOnDiskDatabaseWAL(t)
				defer db.Close()
				mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT)")
				run := db.Execute
				if api == "request" {
					run = db.Request
				}
				stmt := &command.Statement{
					Sql:        "INSERT INTO foo VALUES (:id, :name) RETURNING name",
					ForceQuery: force,
					Parameters: []*command.Parameter{
						{Name: "name", Value: &command.Parameter_S{S: "fiona"}},
						{Name: "id", Value: &command.Parameter_I{I: 42}},
					},
				}
				results, err := run(&command.Request{Statements: []*command.Statement{stmt, stmt}}, false)
				if err != nil || len(results) != 2 {
					t.Fatalf("expected two results, got %v, err=%v", results, err)
				}
				rows := results[0].GetQ().GetValues()
				if !results[0].GetMutated() || len(rows) != 1 || len(rows[0].Parameters) != 1 || rows[0].Parameters[0].GetS() != "fiona" {
					t.Fatalf("unexpected RETURNING result: %v", results[0])
				}
				failure := results[1].GetE()
				if results[1].GetMutated() || failure.GetError() == "" || failure.GetError() != failure.GetErrorV2().GetMessage() ||
					failure.GetErrorV2().GetSqlite().GetExtendedCode() != int32(sqlite3.ErrConstraintPrimaryKey) {
					t.Fatalf("expected a structured primary key violation, got %v", results[1])
				}
			})
		}
	}
}

// BenchmarkConnExecute measures a parameterized write with a request timeout.
func BenchmarkConnExecute(b *testing.B) {
	for _, tc := range []struct {
		name   string
		sql    string
		errExp bool
	}{
		{"update", "UPDATE foo SET value = ? WHERE id = ?", false},
		{"returning", "UPDATE foo SET value = ? WHERE id = ? RETURNING value", false},
		{"constraint", "UPDATE foo SET id = ? WHERE id = ?", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, _ := mustCreateOnDiskDatabaseWAL(b)
			defer db.Close()
			mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY, value INTEGER)")
			mustExecute(db, "INSERT INTO foo VALUES (1, 0), (2, 0)")
			conn, err := db.AcquireWriter(b.Context())
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			req := &command.Request{
				DbTimeout: int64(time.Second),
				Statements: []*command.Statement{{
					Sql: tc.sql,
					Parameters: []*command.Parameter{
						{Value: &command.Parameter_I{I: 2}},
						{Value: &command.Parameter_I{I: 1}},
					},
				}},
			}
			b.ReportAllocs()
			for b.Loop() {
				results, err := conn.Execute(b.Context(), req, false)
				if err != nil || len(results) != 1 || (results[0].GetE().GetError() != "") != tc.errExp {
					b.Fatalf("unexpected result: %v, err=%v", results, err)
				}
			}
		})
	}
}
