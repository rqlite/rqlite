package db

import (
	"context"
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

// Test_PinnedReader_ReadOnly verifies that the dedicated reader opens with
// the database and enforces the same restrictions as ordinary readers.
func Test_PinnedReader_ReadOnly(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	db.SetMaxReadOnlyConns(3)
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	pools := stats["conn_pool_stats"].(map[string]any)
	pinned, ok := pools["pinned_ro"].(*PoolStats)
	if !ok || pinned.MaxOpenConnections != 1 || pinned.Idle != 1 {
		t.Fatalf("expected one idle pinned reader and a limit of one, got %+v", pinned)
	}

	ctx := context.Background()
	conn, err := db.pinnedReader.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		"CREATE TABLE foo (id INTEGER)",
		"CREATE TEMP TABLE tmp (id INTEGER)",
		"PRAGMA query_only = OFF",
		"ATTACH ':memory:' AS other",
	} {
		if err := conn.exec(ctx, stmt); err == nil {
			t.Errorf("pinned reader allowed %s", stmt)
		}
	}
}

// Test_PinnedReader_ClockAndRandom verifies that the dedicated reader can
// use a fixed time and seed without changing the time on other connections.
func Test_PinnedReader_ClockAndRandom(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	ctx := context.Background()
	conn, err := db.pinnedReader.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.clock == nil || !conn.seededRandom {
		t.Fatal("pinned reader lacks a clock or seedable random functions")
	}
	const pinned = 1_000_000_000
	conn.clock.Pin(time.Unix(pinned, 0))
	defer conn.clock.Unpin()
	if err := conn.seedRandom([sqlite3.RandomSeedSize]byte{}); err != nil {
		t.Fatal(err)
	}
	defer conn.unseedRandom()

	var now int64
	var blob string
	if err := conn.conn.QueryRowContext(ctx, "SELECT unixepoch(), hex(randomblob(8))").Scan(&now, &blob); err != nil {
		t.Fatal(err)
	}
	if now != pinned || blob != zeroSeedBlob1 {
		t.Fatalf("unexpected time %d or random value %s", now, blob)
	}
	for role, p := range map[string]*pool{"writer": &db.writer.pool, "reader": &db.readers.pool} {
		if err := p.sqlDB.QueryRow("SELECT unixepoch()").Scan(&now); err != nil {
			t.Fatal(err)
		}
		if now == pinned {
			t.Errorf("%s sees the pinned reader's time", role)
		}
	}
}

// Test_PinnedReader_FailedOpen verifies that a failure opening the pinned
// reader releases both its clock and the writer's clock.
func Test_PinnedReader_FailedOpen(t *testing.T) {
	cfg := NewConfig(ConnConfig{}, true)
	cfg.Readers.Extensions = []string{t.TempDir() + "/missing"}
	next := clockVFSSeq.Load() + 1
	if db, err := OpenWithConfig(mustTempPath(t), cfg); err == nil {
		db.Close()
		t.Fatal("opened database with a missing reader extension")
	}
	assertClockUnregistered(t, fmt.Sprintf("rqlite-clock-%d", next))
	assertClockUnregistered(t, fmt.Sprintf("rqlite-clock-%d", next+1))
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
