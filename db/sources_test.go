package db

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/go-sqlite3"
	command "github.com/rqlite/rqlite/v10/command/proto"
)

// Test_Pool_PragmaPolicy verifies that connections borrowed from a pool
// share its PRAGMA policy.
func Test_Pool_PragmaPolicy(t *testing.T) {
	policy := &sqlite3.PragmaPolicy{ReadOnly: []string{"page_count"}}
	p := newPool(&ConnConfig{}, ":memory:", nil, nil, policy)
	defer p.close()
	for range 2 {
		conn, err := p.acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if conn.pragmaPolicy != policy {
			t.Fatal("connection did not inherit the pool's PRAGMA policy")
		}
	}
}

// Test_ReaderPool_ReleaseTransaction verifies that returning a reader with
// an unfinished transaction allows immediate WAL truncation and lets the
// next query see newly committed data.
func Test_ReaderPool_ReleaseTransaction(t *testing.T) {
	for _, begin := range []string{"BEGIN", "SAVEPOINT s"} {
		t.Run(begin, func(t *testing.T) {
			db, _ := mustCreateOnDiskDatabaseWAL(t)
			defer db.Close()
			db.SetMaxReadOnlyConns(1)
			mustExecute(db, "CREATE TABLE foo(v INTEGER); INSERT INTO foo VALUES(1)")

			const query = "SELECT v FROM foo"
			rows, err := db.Query(&command.Request{Statements: []*command.Statement{
				{Sql: begin}, {Sql: query},
			}}, false)
			if err != nil || len(rows) != 2 || rows[0].Error != "" || asJSON(rows[1].Values) != "[[1]]" {
				t.Fatalf("initial query returned %v, %v", rows, err)
			}
			if got := db.readers.poolStats().Idle; got != 1 {
				t.Fatalf("expected the reader to be available for reuse, got %d idle", got)
			}

			mustExecute(db, "UPDATE foo SET v=2")
			// Try to truncate the WAL while the reader is idle. If the reader
			// hadn't rolled back its transaction, it would block this checkpoint.
			if err := db.CheckpointTruncateWithTimeout(0); err != nil {
				t.Errorf("checkpoint with idle reader: %v", err)
			}
			if got := asJSON(mustQuery(db, query)[0].Values); got != "[[2]]" {
				t.Errorf("next query returned %s, want [[2]]", got)
			}
		})
	}
}

// Test_ReaderPool_QueryError verifies that a statement error after BEGIN
// leaves the reader ready to start a new transaction.
func Test_ReaderPool_QueryError(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	db.SetMaxReadOnlyConns(1)
	rows, err := db.Query(&command.Request{Statements: []*command.Statement{
		{Sql: "BEGIN"}, {Sql: "SELECT * FROM missing"},
	}}, false)
	if err != nil || len(rows) != 2 || rows[0].Error != "" || rows[1].Error == "" {
		t.Fatalf("expected only the second statement to fail, got %v, %v", rows, err)
	}
	if open, err := db.readers.inTransaction(); err != nil || open {
		t.Fatalf("reader transaction open after query error: %t, %v", open, err)
	}
}

// Test_ReaderPool_RollbackFailure verifies that a reader whose transaction
// cannot be rolled back is discarded and Close reports the failure.
func Test_ReaderPool_RollbackFailure(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	reader, err := db.AcquireReader(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err := reader.exec(t.Context(), "BEGIN"); err != nil {
		t.Fatal(err)
	}
	// Make SQLite reject the cleanup statement on this connection.
	if err := reader.conn.Raw(func(raw any) error {
		raw.(*sqlite3.SQLiteConn).RegisterAuthorizer(func(op int, arg, _, _ string) int {
			if op == sqlite3.SQLITE_TRANSACTION && arg == "ROLLBACK" {
				return sqlite3.SQLITE_DENY
			}
			return sqlite3.SQLITE_OK
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); !errors.Is(err, driver.ErrBadConn) {
		t.Errorf("expected a discarded connection, got %v", err)
	}
	if got := db.readers.poolStats().OpenConnections; got != 0 {
		t.Errorf("expected no remaining readers, got %d", got)
	}
}

func Test_WriterClock_CloseBorrowed(t *testing.T) {
	db, err := Open(t.TempDir()+"/test.db", false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.AcquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	name := db.writer.clock.Name()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if clock, err := sqlite3.RegisterClockVFS(name); err == nil {
		clock.Unregister()
		t.Fatal("clock was unregistered before the borrowed writer closed")
	}

	// A borrower may finish its work after the database closes, so its
	// clock must still be usable.
	rows, err := conn.Request(context.Background(), &command.Request{
		PinTime: true,
		Statements: []*command.Statement{{
			Sql:       "SELECT datetime('now')",
			Timestamp: &command.Timestamp{UnixNano: time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC).UnixNano()},
		}},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := asJSON(rows[0].GetQ().GetValues()); got != `[["2001-09-09 01:46:40"]]` {
		t.Fatalf("unexpected borrowed writer time: %s", got)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	assertClockUnregistered(t, name)
}

func Test_WriterClock_ConcurrentClose(t *testing.T) {
	db, err := Open(t.TempDir()+"/test.db", false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.AcquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	name := db.writer.clock.Name()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		for _, close := range []func() error{db.Close, conn.Close} {
			wg.Go(func() {
				<-start
				if err := close(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	assertClockUnregistered(t, name)
}

func Test_WriterClock_FailedAcquire(t *testing.T) {
	db, err := Open(t.TempDir()+"/test.db", false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.AcquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	name := db.writer.clock.Name()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if other, err := db.AcquireWriter(ctx); err == nil {
		other.Close()
		t.Fatal("acquired writer with cancelled context")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	assertClockUnregistered(t, name)
}

func Test_WriterClock_FailedOpen(t *testing.T) {
	// No database can open on a directory. Its clock registration must be
	// released by the constructor's error path.
	next := clockVFSSeq.Load() + 1
	if db, err := Open(t.TempDir(), false, true); err == nil {
		db.Close()
		t.Fatal("opened database on a directory")
	}
	assertClockUnregistered(t, fmt.Sprintf("rqlite-clock-%d", next))
}

func Test_WriterClock_CloseWaitingAcquire(t *testing.T) {
	db, err := Open(t.TempDir()+"/test.db", false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.AcquireWriter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	name := db.writer.clock.Name()
	done := make(chan error, 1)
	go func() {
		other, err := db.AcquireWriter(context.Background())
		if err == nil {
			other.Close()
		}
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for db.writer.sqlDB.Stats().WaitCount == 0 {
		if time.Now().After(deadline) {
			t.Fatal("second acquisition did not wait for the writer")
		}
		time.Sleep(time.Millisecond)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("acquired writer after database closed")
		}
	case <-time.After(time.Second):
		t.Fatal("closing the database did not unblock the waiting acquisition")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	assertClockUnregistered(t, name)
}

func assertClockUnregistered(t *testing.T, name string) {
	t.Helper()
	clock, err := sqlite3.RegisterClockVFS(name)
	if err != nil {
		t.Fatalf("clock still registered: %s", err)
	}
	if err := clock.Unregister(); err != nil {
		t.Fatal(err)
	}
}
