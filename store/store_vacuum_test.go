package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/rarchive"
	"github.com/rqlite/rqlite/v10/snapshot"
)

// Test_SingleNodeBackupBinaryVacuum tests that requesting a vacuumed binary-formatted
// backup works as expected.
func Test_SingleNodeBackupBinaryVacuum(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE foo (id integer not null primary key, name text);
INSERT INTO "foo" VALUES(1,'fiona');
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load simple dump: %s", err.Error())
	}

	checkDB := func(path string) {
		t.Helper()
		// Open the backup file using the DB layer and check the data.
		dstDB, err := db.Open(path, false, false)
		if err != nil {
			t.Fatalf("unable to open backup database, %s", err.Error())
		}
		defer dstDB.Close()
		qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}

	/////////////////////////////////////////////////////////////////////
	// Vacuumed backup, database may not be bit-for-bit identical, but
	// records should be OK.
	vf, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer vf.Close()
	if n, err := s.Backup(context.Background(), backupRequestBinary(true, true, false), vf); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	} else if fi, err := vf.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}
	checkDB(vf.Name())

	/////////////////////////////////////////////////////////////////////
	// Compressed and vacuumed backup.
	gzf, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer gzf.Close()
	if n, err := s.Backup(context.Background(), backupRequestBinary(true, true, true), gzf); err != nil {
		t.Fatalf("Compressed backup failed %s", err.Error())
	} else if fi, err := gzf.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}

	// Gzip decompress file to a new temp file
	guzf, err := rarchive.Gunzip(gzf.Name())
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer func() {
		if err := fsutil.Remove(guzf); err != nil {
			t.Errorf("failed to remove gunzipped file: %s", err.Error())
		}
	}()
	checkDB(guzf)
}

// Test_OpenStoreSingleNode_VacuumFullNeeded tests that running a VACUUM
// does not mean a full snapshot is needed.
func Test_OpenStoreSingleNode_VacuumFullNeeded(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	if err := s.Snapshot(0); err != nil {
		t.Fatalf("failed to snapshot store: %s", err.Error())
	}
	if dn, err := s.snapshotStore.DueNext(); err != nil {
		t.Fatalf("failed to check snapshot due next: %s", err.Error())
	} else if dn != snapshot.Incremental {
		t.Fatalf("expected incremental snapshot due next, got %s", dn)
	}
	if err := s.Vacuum(); err != nil {
		t.Fatalf("failed to vacuum database: %s", err.Error())
	}
	if dn, err := s.snapshotStore.DueNext(); err != nil {
		t.Fatalf("failed to check snapshot due next: %s", err.Error())
	} else if dn != snapshot.Incremental {
		t.Fatalf("expected incremental snapshot due next, got %s", dn)
	}
}

func Test_SingleNodeExplicitVacuumOK(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	s.SnapshotThreshold = 65536
	s.SnapshotInterval = 1 * time.Hour
	s.SnapshotThresholdWALSize = 1024 * 1024 * 1024 // Ensure WAL size doesn't trigger.
	s.AutoVacInterval = 1 * time.Hour

	doVacuum := func() {
		er := executeRequestFromString(`VACUUM`, false, false)
		_, _, err := s.Execute(context.Background(), er)
		if err != nil {
			t.Fatalf("failed to execute on single node: %s", err.Error())
		}
	}
	doQuery := func() {
		qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
		qr.Level = proto.ConsistencyLevel_STRONG
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[100]]}]`, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	for range 100 {
		_, _, err := s.Execute(context.Background(), executeRequestFromString(`INSERT INTO foo(name) VALUES("fiona")`, false, false))
		if err != nil {
			t.Fatalf("failed to execute INSERT on single node: %s", err.Error())
		}
	}

	// Do a snapshot, so that the next snapshot will have to deal with a WAL that has been
	// modified by the upcoming VACUUM.
	if err := s.Snapshot(0); err != nil {
		t.Fatalf("failed to snapshot single-node store: %s", err.Error())
	}

	// VACUUM, and then query the data, make sure it looks good.
	doVacuum()
	doQuery()
	if dn, err := s.snapshotStore.DueNext(); err != nil {
		t.Fatalf("failed to check snapshot due next: %s", err.Error())
	} else if dn != snapshot.Incremental {
		t.Fatalf("expected incremental snapshot due next post explicit VACUUM, got %s", dn)
	}

	// The next snapshot will be incremental.
	if err := s.Snapshot(0); err != nil {
		t.Fatalf("failed to snapshot single-node store: %s", err.Error())
	}
	doQuery()

	// Restart node
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close store: %s", err.Error())
	}
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open store: %s", err.Error())
	}
	defer s.Close(true)
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	doQuery()
}

// Test_SingleNodeAttachAndVacuumIntoBlocked tests that no request to the
// Store can attach a database file, or write the database out to one with
// VACUUM INTO, and that the Store carries on working afterwards.
func Test_SingleNodeAttachAndVacuumIntoBlocked(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	_, _, err := s.Execute(context.Background(), executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(name) VALUES("fiona")`,
	}, false, false))
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	target := filepath.Join(t.TempDir(), "target.db")

	for _, tt := range []struct {
		sql string
		exp string
	}{
		{fmt.Sprintf("ATTACH DATABASE '%s' AS other", target), "not authorized"},
		{fmt.Sprintf("VACUUM INTO '%s'", target), "authorization denied"},
	} {
		// As a write, which goes through the Raft log.
		er, _, err := s.Execute(context.Background(), executeRequestFromString(tt.sql, false, false))
		if err != nil {
			t.Fatalf("%s: failed to execute on single node: %s", tt.sql, err.Error())
		}
		if len(er) != 1 {
			t.Fatalf("%s: expected 1 execute result, got %d", tt.sql, len(er))
		}
		if got := er[0].GetE().GetError(); got != tt.exp {
			t.Fatalf("%s: expected execute error %q, got %q", tt.sql, tt.exp, got)
		}

		// As a read, which does not.
		qr := queryRequestFromString(tt.sql, false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		rows, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("%s: failed to query single node: %s", tt.sql, err.Error())
		}
		if len(rows) != 1 {
			t.Fatalf("%s: expected 1 query result, got %d", tt.sql, len(rows))
		}
		if got := rows[0].GetError(); got != tt.exp {
			t.Fatalf("%s: expected query error %q, got %q", tt.sql, tt.exp, got)
		}

		// As a unified request.
		eqr := executeQueryRequestFromString(tt.sql, proto.ConsistencyLevel_WEAK, false, false, false)
		resp, _, _, err := s.Request(context.Background(), eqr)
		if err != nil {
			t.Fatalf("%s: failed to request on single node: %s", tt.sql, err.Error())
		}
		if len(resp) != 1 {
			t.Fatalf("%s: expected 1 request result, got %d", tt.sql, len(resp))
		}
		got := resp[0].GetQ().GetError()
		if e := resp[0].GetE(); e != nil {
			got = e.GetError()
		}
		if got != tt.exp {
			t.Fatalf("%s: expected request error %q, got %q", tt.sql, tt.exp, got)
		}

		if fsutil.PathExists(target) {
			t.Fatalf("%s: file created at %s", tt.sql, target)
		}
	}

	// The database is unharmed, and a plain VACUUM still works.
	if _, _, err := s.Execute(context.Background(), executeRequestFromString(`VACUUM`, false, false)); err != nil {
		t.Fatalf("failed to execute VACUUM on single node: %s", err.Error())
	}
	qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SingleNodeExplicitVacuumOK_Stress(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	s.SnapshotThreshold = 50
	s.SnapshotInterval = 100 * time.Millisecond
	s.AutoVacInterval = 1 * time.Hour

	doVacuum := func() {
		er := executeRequestFromString(`VACUUM`, false, false)
		_, _, err := s.Execute(context.Background(), er)
		if err != nil {
			t.Fatalf("failed to execute on single node: %s", err.Error())
		}
	}
	doQuery := func() bool {
		qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
		qr.Level = proto.ConsistencyLevel_STRONG
		r, _, _, err := s.Query(context.Background(), qr)
		return err == nil && asJSON(r) == `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2500]]}]`
	}

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Create a table
	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Insert a bunch of data concurrently, and do VACUUMs; putting some load on the Store.
	var wg sync.WaitGroup
	wg.Add(6)
	insertFn := func() {
		defer wg.Done()
		for range 500 {
			_, _, err := s.Execute(context.Background(), executeRequestFromString(`INSERT INTO foo(name) VALUES("fiona")`, false, false))
			if err != nil {
				t.Errorf("failed to execute INSERT on single node: %s", err.Error())
			}
		}
	}
	for range 5 {
		go insertFn()
	}
	go func() {
		defer wg.Done()
		for range 10 {
			doVacuum()
			time.Sleep(time.Second)
		}
	}()
	wg.Wait()

	// Check query results
	testPoll(t, doQuery, 100*time.Millisecond, 5*time.Second)

	// Restart the Store, make sure it still works.
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close store: %s", err.Error())
	}
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open store: %s", err.Error())
	}
	defer s.Close(true)
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, doQuery, 100*time.Millisecond, 5*time.Second)
}

// Test_SingleNode_AutoVacuum checks that auto-vacuum waits for readiness,
// runs without a snapshot, and survives a snapshot and restart.
func Test_SingleNode_AutoVacuum(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	s.AutoVacInterval = 50 * time.Millisecond
	ready := make(chan struct{})
	s.RegisterReadyChannel(ready)
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	failed := stats.Get(numAutoVacuumsFailed).String()
	time.Sleep(2 * s.AutoVacInterval)
	if s.DBAppliedIndex() != 0 || stats.Get(numAutoVacuumsFailed).String() != failed {
		t.Fatal("unexpected auto-vacuum before the leader was ready")
	}

	close(ready)
	testPoll(t, func() bool { return s.DBAppliedIndex() > 0 }, 10*time.Millisecond, 5*time.Second)
	if err := s.Snapshot(0); err != nil {
		t.Fatal(err)
	}

	// Wait for another automatic VACUUM to advance the log, then check
	// that the next snapshot can still be incremental.
	idx := s.DBAppliedIndex()
	testPoll(t, func() bool { return s.DBAppliedIndex() > idx }, 10*time.Millisecond, 5*time.Second)
	if dn, err := s.snapshotStore.DueNext(); err != nil || dn != snapshot.Incremental {
		t.Fatalf("expected incremental snapshot after VACUUM, got %s, err %v", dn, err)
	}
	if err := s.Close(true); err != nil {
		t.Fatal(err)
	}

	// Reopening the same Store starts a new worker.
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	idx = s.DBAppliedIndex()
	testPoll(t, func() bool { return s.DBAppliedIndex() > idx }, 10*time.Millisecond, 5*time.Second)
}

// A committed VACUUM can still fail in SQLite if the writer is in a transaction.
func Test_SingleNode_AutoVacuum_SQLFailure(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	s.AutoVacInterval = time.Hour
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	mustExecute(t, s, []string{"BEGIN"})
	succeeded := stats.Get(numAutoVacuums).String()
	failed := stats.Get(numAutoVacuumsFailed).String()
	s.doAutoVacuum()
	if stats.Get(numAutoVacuumsFailed).String() == failed {
		t.Fatal("expected VACUUM in a transaction to count as a failure")
	}
	if stats.Get(numAutoVacuums).String() != succeeded {
		t.Fatal("failed VACUUM recorded as successful")
	}
	mustExecute(t, s, []string{"ROLLBACK"})
	s.doAutoVacuum()
	if stats.Get(numAutoVacuums).String() == succeeded {
		t.Fatal("expected VACUUM to succeed after rollback")
	}
}

func Test_SingleNode_SnapshotWithAutoVac_Stress(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	s.SnapshotThreshold = 50
	s.SnapshotInterval = 100 * time.Millisecond
	s.AutoVacInterval = 500 * time.Millisecond

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Create a table
	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Insert a bunch of data concurrently, putting some load on the Store.
	var wg sync.WaitGroup
	wg.Add(5)
	insertFn := func() {
		defer wg.Done()
		for range 500 {
			_, _, err := s.Execute(context.Background(), executeRequestFromString(`INSERT INTO foo(name) VALUES("fiona")`, false, false))
			if err != nil {
				t.Errorf("failed to execute INSERT on single node: %s", err.Error())
			}
		}
	}
	for range 5 {
		go insertFn()
	}
	wg.Wait()

	// Query the data, make sure it looks good after all this.
	qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG // Key to ensuring previous logs are applied.
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2500]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Restart the Store, make sure all looks good.
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close store: %s", err.Error())
	}
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open store: %s", err.Error())
	}
	defer s.Close(true)
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2500]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}
