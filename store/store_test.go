package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/encoding"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/random"
	"github.com/rqlite/rqlite/v10/internal/rarchive"
	"github.com/rqlite/rqlite/v10/snapshot"
	rlog "github.com/rqlite/rqlite/v10/store/log"
	"github.com/rqlite/rqlite/v10/testdata/chinook"
)

// testRaftTimeout is the Raft heartbeat, election, and leader-lease timeout
// used by Stores created for testing.
const testRaftTimeout = 200 * time.Millisecond

// Test_NonOpenStore tests that a non-open Store handles public methods correctly.
func Test_NonOpenStore(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	if err := s.Stepdown(false, ""); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if _, err := s.Optimize(DefaultAnalyzeLimit); err != ErrNotOpen {
		t.Fatalf("Optimize on unopened store returned %v", err)
	}
	if s.IsLeader() {
		t.Fatalf("store incorrectly marked as leader")
	}
	if s.HasLeader() {
		t.Fatalf("store incorrectly marked as having leader")
	}
	if _, err := s.IsVoter(); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if s.State() != Unknown {
		t.Fatalf("wrong cluster state returned for non-open store")
	}
	if _, err := s.CommitIndex(); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if _, err := s.LeaderCommitIndex(); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if addr, err := s.LeaderAddr(); addr != "" || err != nil {
		t.Fatalf("wrong leader address returned for non-open store: %s", addr)
	}
	if id, err := s.LeaderID(); id != "" || err != nil {
		t.Fatalf("wrong leader ID returned for non-open store: %s", id)
	}
	if addr, id := s.LeaderWithID(); addr != "" || id != "" {
		t.Fatalf("wrong leader address and ID returned for non-open store: %s", id)
	}
	if s.HasLeaderID() {
		t.Fatalf("store incorrectly marked as having leader ID")
	}
	if _, err := s.Nodes(); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
}

// Test_OpenStoreSingleNode tests that a single node basically operates.
func Test_OpenStoreSingleNode(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}

	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if !s.HasLeaderID() {
		t.Fatalf("store not marked as having leader ID")
	}
	_, err = s.LeaderAddr()
	if err != nil {
		t.Fatalf("failed to get leader address: %s", err.Error())
	}
	id, err := waitForLeaderID(s, 10*time.Second)
	if err != nil {
		t.Fatalf("failed to retrieve leader ID: %s", err.Error())
	}
	if got, exp := id, s.raftID; got != exp {
		t.Fatalf("wrong leader ID returned, got: %s, exp %s", got, exp)
	}
	node, err := s.Leader()
	if err != nil {
		t.Fatalf("failed to retrieve leader node: %s", err.Error())
	}
	if node == nil {
		t.Fatalf("leader node should not be nil")
	}
	if node.ID != s.raftID {
		t.Fatalf("wrong leader ID returned, got: %s, exp %s", node.ID, s.raftID)
	}
	if node.Addr != s.Addr() {
		t.Fatalf("wrong leader address returned, got: %s, exp %s", node.Addr, s.Addr())
	}

	if followers, err := s.Followers(); err != nil {
		t.Fatalf("failed to retrieve followers: %s", err.Error())
	} else if len(followers) != 0 {
		t.Fatalf("expected no followers, got %d", len(followers))
	}

	if !s.IsStandalone() {
		t.Fatalf("store not marked as standalone")
	}
}

// Test_OpenStoreRecoveryREADME tests that the README explaining the purpose
// of the peers directory is written when the Store is opened, and is written
// again on the next open if it has been removed.
func Test_OpenStoreRecoveryREADME(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	readmePath := filepath.Join(filepath.Dir(s.peersPath), recoveryREADMEName)

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if !fsutil.FileExists(readmePath) {
		t.Fatalf("recovery README does not exist at %s after open", readmePath)
	}
	if got, exp := string(mustReadFile(readmePath)), recoveryREADME; got != exp {
		t.Fatalf("recovery README has wrong contents, got: %s, exp: %s", got, exp)
	}
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close single-node store: %s", err.Error())
	}

	if err := fsutil.Remove(readmePath); err != nil {
		t.Fatalf("failed to remove recovery README: %s", err.Error())
	}
	if fsutil.FileExists(readmePath) {
		t.Fatalf("recovery README still exists at %s after removal", readmePath)
	}

	if err := s.Open(); err != nil {
		t.Fatalf("failed to reopen single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if !fsutil.FileExists(readmePath) {
		t.Fatalf("recovery README does not exist at %s after reopen", readmePath)
	}
}

// Test_SingleNodeSkipApply verifies that replay recreates a table after restart
// unless the CREATE TABLE command is marked SkipApply.
func Test_SingleNodeSkipApply(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	defer s.Close(true)
	s.NoSnapshotOnClose = true

	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	const tableQuery = "SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'foo'"
	er := executeRequestFromString("CREATE TABLE foo (id INTEGER PRIMARY KEY)", false, false)
	_, idx, err := s.Execute(t.Context(), er)
	if err != nil {
		t.Fatal(err)
	}
	localRows(t, s, tableQuery, 1)

	reopenAndReplay := func() {
		t.Helper()
		// Closing the store also closes its Raft listener.
		s.ly = mustMockLayer(ln.Addr().String())
		if err := s.Open(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.WaitForLeader(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		if err := s.Barrier(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(true); err != nil {
		t.Fatal(err)
	}
	reopenAndReplay()
	localRows(t, s, tableQuery, 1)

	// Change only SkipApply in the original CREATE TABLE entry.
	if err := s.Close(true); err != nil {
		t.Fatal(err)
	}
	func() {
		l, err := rlog.New(s.raftDBPath, s.NoFreeListSync)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()

		var entry raft.Log
		if err := l.GetLog(idx, &entry); err != nil {
			t.Fatal(err)
		}
		var cmd proto.Command
		if err := command.Unmarshal(entry.Data, &cmd); err != nil {
			t.Fatal(err)
		}
		cmd.SkipApply = true
		entry.Data, err = command.Marshal(&cmd)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.StoreLog(&entry); err != nil {
			t.Fatal(err)
		}
	}()

	reopenAndReplay()
	localRows(t, s, tableQuery, 0)
}

func Test_SingleNodeDBAppliedIndex(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	// Open the store, ensure DBAppliedIndex is at initial value.
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if got, exp := s.DBAppliedIndex(), uint64(0); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}

	// Execute a command, and ensure DBAppliedIndex is updated.
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	if got, exp := s.DBAppliedIndex(), uint64(3); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}
	er = executeRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	if got, exp := s.DBAppliedIndex(), uint64(4); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}

	// Do a strong query, and ensure DBAppliedIndex is not updated,
	// since strong queries do not modify the database, though they
	// do go through the Raft log.
	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	_, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if got, exp := s.DBAppliedIndex(), uint64(4); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}

	// Do a weak query, and ensure DBAppliedIndex is not updated.
	qr = queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_WEAK
	_, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if got, exp := s.DBAppliedIndex(), uint64(4); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}

	// Modify the database again. The Raft index will be 6 because of
	// the strong query at index 5.
	er = executeRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	if got, exp := s.DBAppliedIndex(), uint64(6); exp != got {
		t.Fatalf("wrong DB applied index, got: %d, exp %d", got, exp)
	}

	// Restart the node, and ensure DBAppliedIndex is set to the correct value.
	// It can take a second or two for the apply loop to run.
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close single-node store: %s", err.Error())
	}
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, func() bool {
		return s.DBAppliedIndex() == uint64(6) // 6, same as above.
	}, 100*time.Millisecond, 2*time.Second)
}

// Test_SingleNodeDBAppliedIndex_RequestReturning verifies that a write with
// RETURNING advances the database applied index and a strong read leaves it unchanged.
func Test_SingleNodeDBAppliedIndex_RequestReturning(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err)
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("error waiting for leader: %s", err)
	}

	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT)`, false, false)
	if r, _, err := s.Execute(context.Background(), er); err != nil {
		t.Fatalf("failed to create table: %s", err)
	} else if got, exp := asJSON(r), `[{}]`; got != exp {
		t.Fatalf("unexpected create result: got %s, exp %s", got, exp)
	}

	tests := []struct {
		name     string
		sql      string
		expected string
	}{
		{
			name:     "insert",
			sql:      `INSERT INTO foo VALUES (1, 'fiona') RETURNING id, name`,
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`,
		},
		{
			name:     "update",
			sql:      `UPDATE foo SET name = 'declan' WHERE id = 1 RETURNING id, name`,
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"declan"]]}]`,
		},
		{
			name:     "delete",
			sql:      `DELETE FROM foo WHERE id = 1 RETURNING id, name`,
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"declan"]]}]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := s.DBAppliedIndex()
			eqr := executeQueryRequestFromString(tt.sql, proto.ConsistencyLevel_WEAK, false, false, false)
			r, _, idx, err := s.Request(context.Background(), eqr)
			if err != nil {
				t.Fatalf("failed to execute RETURNING request: %s", err)
			}
			if got := asJSON(r); got != tt.expected {
				t.Fatalf("unexpected RETURNING result: got %s, exp %s", got, tt.expected)
			}
			if got := s.DBAppliedIndex(); got != idx || got <= before {
				t.Errorf("wrong DB applied index after RETURNING: got %d, exp %d, previous %d", got, idx, before)
			}

			// Strong reads pass through the FSM but must not mark the database changed,
			// even when ForceQuery is set on the statement.
			before = s.DBAppliedIndex()
			eqr = executeQueryRequestFromString(`SELECT COUNT(*) FROM foo`, proto.ConsistencyLevel_STRONG, false, false, false)
			eqr.Request.Statements[0].ForceQuery = true
			r, _, idx, err = s.Request(context.Background(), eqr)
			if err != nil {
				t.Fatalf("failed to execute strong read request: %s", err)
			}
			if len(r) != 1 || r[0].GetQ() == nil || r[0].GetQ().Error != "" {
				t.Fatalf("unexpected strong read result: %s", asJSON(r))
			}
			if idx <= before {
				t.Fatalf("strong read did not advance Raft index: got %d, previous DB index %d", idx, before)
			}
			if got := s.DBAppliedIndex(); got != before {
				t.Fatalf("strong read changed DB applied index: got %d, exp %d", got, before)
			}
		})
	}
}

func Test_SingleNode_WaitForCommitIndex(t *testing.T) {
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
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// There should be at least 1 entry in the log.
	if err := s.WaitForCommitIndex(1, 100*time.Second); err != nil {
		t.Fatalf("failed to wait for commit index: %s", err.Error())
	}
	// It should time out waiting for the commit index to be way larger.
	if err := s.WaitForCommitIndex(1000, 100*time.Millisecond); err == nil {
		t.Fatalf("should have timed out waiting for commit index")
	}
}

// Test_SingleNodeTempFileCleanup verifies that opening the Store removes
// scratch files left by interrupted restores, backups and boots.
func Test_SingleNodeTempFileCleanup(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	// Create temporary files in the Store directory.
	for _, pattern := range []string{
		restoreScratchPattern,
		backupScratchPattern,
		bootScratchPattern,
	} {
		f, err := createTemp(s.raftDir, pattern)
		if err != nil {
			t.Fatalf("failed to create temporary file: %s", err.Error())
		}
		f.Close()
	}

	// Open the Store, which should clean up the temporary files.
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)

	// Confirm temporary files have been cleaned up.
	for _, pattern := range []string{
		restoreScratchPattern,
		backupScratchPattern,
		bootScratchPattern,
	} {
		matches, err := filepath.Glob(filepath.Join(s.raftDir, pattern))
		if err != nil {
			t.Fatalf("failed to glob temporary files: %s", err.Error())
		}
		if len(matches) != 0 {
			t.Fatalf("temporary files not cleaned up: %s", matches)
		}
	}
}

// Test_SingleNodeBackupBinary_NoLogs tests that a Store correctly responds to a backup
// request even when no data has been written to the database.
func Test_SingleNodeBackupBinary_NoLogs(t *testing.T) {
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

	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	if n, err := s.Backup(context.Background(), backupRequestBinary(true, false, false), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	} else if fi, err := f.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}
	if !filesIdentical(f.Name(), s.dbPath) {
		t.Fatalf("backup file not identical to database file")
	}
}

// Test_SingleNodeBackupBinary tests that requesting a binary-formatted
// backup works as expected.
func Test_SingleNodeBackupBinary(t *testing.T) {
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

	/////////////////////////////////////////////////////////////////////
	// Non-vacuumed backup, database should be bit-for-bit identical.
	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	if n, err := s.Backup(context.Background(), backupRequestBinary(true, false, false), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	} else if fi, err := f.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}
	if !filesIdentical(f.Name(), s.dbPath) {
		t.Fatalf("backup file not identical to database file")
	}

	/////////////////////////////////////////////////////////////////////
	// Compressed backup.
	gzf, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer gzf.Close()
	if n, err := s.Backup(context.Background(), backupRequestBinary(true, false, true), gzf); err != nil {
		t.Fatalf("Compressed backup failed %s", err.Error())
	} else if fi, err := gzf.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}

	// Gzip decompress file to a new temp file
	guzf, err := rarchive.Gunzip(gzf.Name())
	if err != nil {
		t.Fatalf("Failed to gunzip backup file %s", err.Error())
	}
	defer func() {
		if err := fsutil.Remove(guzf); err != nil {
			t.Errorf("failed to remove gunzipped file: %s", err.Error())
		}
	}()
	if !filesIdentical(guzf, s.dbPath) {
		t.Fatalf("backup file not identical to database file")
	}
}

// Test_StoreSingleNodeNotOpen tests that various methods called on a
// closed Store return ErrNotOpen.
func Test_StoreSingleNodeNotOpen(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	a, err := s.LeaderAddr()
	if err != nil {
		t.Fatalf("failed to get leader address: %s", err.Error())
	}
	if a != "" {
		t.Fatalf("non-empty Leader return for non-open store: %s", a)
	}

	_, err = s.WaitForLeader(1 * time.Second)
	if err != ErrWaitForLeaderTimeout {
		t.Fatalf("wrong wait-for-leader error received for non-open store: %s", err)
	}

	if _, err := s.Stats(); err != nil {
		t.Fatalf("stats fetch returned error for non-open store: %s", err)
	}

	// Sampling can begin before the store has created its Raft instance.
	if values, err := s.RaftMetrics().Read(); err != ErrNotOpen || values != nil {
		t.Fatalf("Raft metrics before Open: got %v, %v", values, err)
	}

	// Check key methods handle being called when Store is not open.

	if err := s.Join(joinRequest("id", "localhost", true)); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if err := s.Notify(notifyRequest("id", "localhost")); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if err := s.Remove(context.Background(), nil); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if err := s.Demote(context.Background(), nil); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if err := s.Promote(context.Background(), nil); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if _, err := s.Nodes(); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if _, err := s.Backup(context.Background(), nil, nil); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}

	if _, _, err := s.Execute(context.Background(), &proto.ExecuteRequest{}); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if _, _, _, err := s.Query(context.Background(), &proto.QueryRequest{}); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
	if err := s.Load(context.Background(), nil); err != ErrNotOpen {
		t.Fatalf("wrong error received for non-open store: %s", err)
	}
}

// Test_OpenStoreCloseSingleNode tests a single node store can be
// opened, closed, and then reopened.
func Test_OpenStoreCloseSingleNode(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if !s.open.Is() {
		t.Fatalf("store not marked as open")
	}

	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, idx, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	testPoll(t, func() bool {
		return idx <= s.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close single-node store: %s", err.Error())
	}
	if s.open.Is() {
		t.Fatalf("store still marked as open")
	}

	// Reopen it and confirm data still there.
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	testPoll(t, func() bool {
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Logf("failed to query single node: %s", err.Error())
			return false
		}
		return asJSON(r[0].Columns) == `["id","name"]` && asJSON(r[0].Values) == `[[1,"fiona"]]`
	}, 100*time.Millisecond, 5*time.Second)

	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close single-node store: %s", err.Error())
	}
}

// Test_StoreLeaderObservation tests observing leader changes works.
func Test_StoreLeaderObservation(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}

	ch1 := make(chan bool)
	ch2 := make(chan bool)
	countCh := make(chan int, 2)
	s.RegisterLeaderChange(ch1)
	s.RegisterLeaderChange(ch2)

	go func() {
		b := <-ch1
		if !b {
			t.Errorf("expected true from ch1, got false")
		}
		countCh <- 1
	}()
	go func() {
		b := <-ch2
		if !b {
			t.Errorf("expected true from ch2, got false")
		}
		countCh <- 2
	}()

	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}

	count := 0
	for {
		select {
		case <-countCh:
			count++
			if count == 2 {
				return
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for all observations")
		}
	}
}

// Test_StoreReady tests that the Store correctly implements the Ready method.
func Test_StoreReady(t *testing.T) {
	s, ln := mustNewStore(t)
	defer s.Close(true)
	defer ln.Close()

	if s.Ready() {
		t.Fatalf("store marked as ready, even store is not open")
	}

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if s.Ready() {
		t.Fatalf("store marked as ready, even though no leader is set")
	}

	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if !s.Ready() {
		t.Fatalf("store not marked as ready even though there is a leader")
	}

	ch1 := make(chan struct{})
	s.RegisterReadyChannel(ch1)
	if s.Ready() {
		t.Fatalf("store marked as ready even though registered channel is open")
	}
	qr := queryRequestFromString("SELECT 1", false, false, false)
	qr.Level = proto.ConsistencyLevel_LINEARIZABLE
	if _, _, _, err := s.Query(t.Context(), qr); !errors.Is(err, ErrNotReady) {
		t.Fatalf("expected ErrNotReady for the first linearizable query, got %v", err)
	}
	close(ch1)
	testPoll(t, s.Ready, 100*time.Millisecond, 2*time.Second)

	ch2 := make(chan struct{})
	s.RegisterReadyChannel(ch2)
	ch3 := make(chan struct{})
	s.RegisterReadyChannel(ch3)
	if s.Ready() {
		t.Fatalf("store marked as ready even though registered channels are open")
	}
	close(ch2)
	close(ch3)
	testPoll(t, s.Ready, 100*time.Millisecond, 2*time.Second)
}

// Test_SingleNodeOptimize verifies that a ready leader applies the requested
// analysis limit and leaves the Raft log alone when no tables need analysis.
func Test_SingleNodeOptimize(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
	if _, err := s.Optimize(DefaultAnalyzeLimit); err != ErrNotLeader {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}

	ready := make(chan struct{})
	s.RegisterReadyChannel(ready)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Optimize(DefaultAnalyzeLimit); err != ErrNotReady {
		t.Fatalf("expected ErrNotReady, got %v", err)
	}
	close(ready)
	testPoll(t, s.Ready, 10*time.Millisecond, 2*time.Second)
	for _, limit := range []int64{-1, 1 << 32} {
		if _, err := s.Optimize(limit); !errors.Is(err, ErrInvalidAnalyzeLimit) {
			t.Fatalf("Optimize(%d): expected ErrInvalidAnalyzeLimit, got %v", limit, err)
		}
	}

	// Identical keys make the sample size visible in sqlite_stat1.
	mustExecute(t, s, []string{
		`CREATE TABLE foo(x INTEGER)`,
		`CREATE INDEX foo_x ON foo(x)`,
		`INSERT INTO foo VALUES (1), (1), (1), (1), (1)`,
	})
	check := func(limit int64, wantTables int, want string) {
		t.Helper()
		n, err := s.Optimize(limit)
		if err != nil {
			t.Fatal(err)
		}
		if n != wantTables {
			t.Fatalf("Optimize(%d): analyzed %d tables, want %d", limit, n, wantTables)
		}
		rows, err := s.db.QueryStringStmt(`SELECT stat FROM sqlite_stat1 WHERE idx='foo_x'`)
		if err != nil {
			t.Fatal(err)
		}
		if got := asJSON(rows[0].Values); got != want {
			t.Fatalf("Optimize(%d): expected %s, got %s", limit, want, asJSON(rows))
		}
	}
	check(1, 1, `[["5 2"]]`)

	// Count each table once, even with two indexes on foo. Zero overrides the previous limit.
	mustExecute(t, s, []string{
		`CREATE INDEX foo_x2 ON foo(x)`,
		`CREATE TABLE bar(x INTEGER UNIQUE)`,
		`INSERT INTO bar VALUES (1)`,
	})
	check(0, 2, `[["5 5"]]`)

	// No tables need analysis now, so the count is zero and the log stays unchanged.
	idx := s.DBAppliedIndex()
	check(DefaultAnalyzeLimit, 0, `[["5 5"]]`)
	if got := s.DBAppliedIndex(); got != idx {
		t.Fatalf("no-op optimization advanced the database index from %d to %d", idx, got)
	}
}

// Test_SingleNodeExecuteQuery tests that a Store correctly responds to a simple
// Execute and Query request.
func Test_SingleNodeExecuteQuery(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeRequest_WriteIgnoresDBTimeout tests that a database timeout
// is not applied to a request which contains a write. Every node must reach
// the same result when it applies a write, which a timeout can't guarantee.
func Test_SingleNodeRequest_WriteIgnoresDBTimeout(t *testing.T) {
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

	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`, false, false)
	if _, _, err := s.Execute(context.Background(), er); err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// A timeout this short has expired by the time the write is applied.
	eqr := executeQueryRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`SELECT * FROM foo`,
	}, proto.ConsistencyLevel_WEAK, false, false, false)
	eqr.Request.DbTimeout = 1
	r, _, _, err := s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to execute request on single node: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}

	// The timeout does apply to a request which only reads. The read is
	// stalled until the timeout expires, so the outcome does not depend on
	// the timeout expiring before a fast read completes.
	eqr = executeQueryRequestFromString(`SELECT * FROM foo`, proto.ConsistencyLevel_WEAK, false, false, false)
	eqr.Request.Statements[0].ForceStall = true
	eqr.Request.DbTimeout = int64(20 * time.Millisecond)
	r, _, _, err = s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to execute read-only request on single node: %s", err.Error())
	}
	if len(r) != 1 || r[0].GetQ().GetError() != db.ErrQueryTimeout.Error() {
		t.Fatalf("expected read-only request to time out, got %s", asJSON(r))
	}
}

// Test_SingleNodeExecuteQuery_Linearizable verifies that
// linearizable queries after a write in the same term skip the no-op.
func Test_SingleNodeExecuteQuery_Linearizable(t *testing.T) {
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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_LINEARIZABLE
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to perform linearizable query on single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if got := s.numNoops.Load(); got != 0 {
		t.Fatalf("expected zero no-ops after a write, got %d", got)
	}

	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to perform linearizable query on single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if got := s.numNoops.Load(); got != 0 {
		t.Fatalf("expected zero no-ops after a write, got %d", got)
	}
}

// Test_SingleNodeExecuteQuery_EXPLAIN verifies that weak requests for query
// plans bypass Raft even when the statement being explained is a write.
func Test_SingleNodeExecuteQuery_EXPLAIN(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Simple read-only statement.
	eqr := executeQueryRequestFromString("EXPLAIN QUERY PLAN SELECT * FROM foo",
		proto.ConsistencyLevel_WEAK, false, false, false)
	resp, _, _, err := s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to perform EXPLAIN SELECT on single node: %s", err.Error())
	}
	if !strings.Contains(asJSON(resp), "SCAN foo") { // Simple check that it looks right
		t.Fatalf("unexpected results for EXPLAIN QUERY PLAN\ngot: %s", asJSON(resp))
	}

	// SQLite reports the read-only flag of the INSERT being explained.
	eqr = executeQueryRequestFromString(`EXPLAIN QUERY PLAN INSERT INTO foo(name) VALUES("fiona")`,
		proto.ConsistencyLevel_WEAK, false, false, false)
	resp, writes, index, err := s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to perform EXPLAIN INSERT on single node: %s", err.Error())
	}
	if writes != 0 || index != 0 {
		t.Fatalf("EXPLAIN INSERT went through Raft: writes=%d index=%d", writes, index)
	}
	if !strings.Contains(asJSON(resp), "columns") { // Simple check that it looks right
		t.Fatalf("unexpected results for EXPLAIN QUERY PLAN\ngot: %s", asJSON(resp))
	}

	// Check that EXPLAIN sent directly to the query endpoint also works OK.
	qr := queryRequestFromString("EXPLAIN QUERY PLAN SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_WEAK
	rows, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to perform EXPLAIN SELECT on single node: %s", err.Error())
	}
	if !strings.Contains(asJSON(rows), "SCAN foo") { // Simple check that it looks right
		t.Fatalf("unexpected results for EXPLAIN QUERY PLAN\ngot: %s", asJSON(rows))
	}

	qr = queryRequestFromString(`EXPLAIN QUERY PLAN INSERT INTO foo(name) VALUES("fiona")`, false, false, false)
	qr.Level = proto.ConsistencyLevel_WEAK
	rows, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to perform EXPLAIN SELECT on single node: %s", err.Error())
	}
	if !strings.Contains(asJSON(rows), "columns") { // Simple check that it looks right
		t.Fatalf("unexpected results for EXPLAIN QUERY PLAN\ngot: %s", asJSON(rows))
	}
}

func Test_SingleNodeExecuteQuery_RETURNING(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	er = executeRequestFromString(`INSERT INTO foo(id, name) VALUES(2, "fiona") RETURNING id`, false, false)
	er.Request.Statements[0].ForceQuery = true
	rows, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute with RETURNING on single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["id"],"types":["integer"],"values":[[2]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for RETURNING query\nexp: %s\ngot: %s", exp, got)
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"],[2,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SingleNodeExecuteQuery_RETURNING_KeywordAsIdent(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, desc TEXT)`,
		`INSERT INTO foo(id, desc) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	er = executeRequestFromString(`INSERT INTO foo(id, desc) VALUES(2, "fiona") RETURNING desc`, false, false)
	er.Request.Statements[0].ForceQuery = true
	rows, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute with RETURNING on single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["desc"],"types":["text"],"values":[["fiona"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for RETURNING query\nexp: %s\ngot: %s", exp, got)
	}

	er = executeRequestFromString(`UPDATE foo SET desc = 'declan' where desc = 'fiona' RETURNING *`, false, false)
	er.Request.Statements[0].ForceQuery = true
	rows, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute with RETURNING on single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","desc"],"types":["integer","text"],"values":[[1,"declan"],[2,"declan"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for RETURNING query\nexp: %s\ngot: %s", exp, got)
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","desc"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"declan"],[2,"declan"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeExecuteQueryFail ensures database level errors are presented by the store.
func Test_SingleNodeExecuteQueryFail(t *testing.T) {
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

	er := executeRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	r, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	if exp, got := "no such table: foo", r[0].GetE().GetError(); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeErrorCodes ensures the structured SQLite error codes survive
// the trip through the Raft log, on the execute, query, and request paths.
func Test_SingleNodeErrorCodes(t *testing.T) {
	// SQLite result codes, see https://www.sqlite.org/rescode.html
	const (
		sqliteError        = 1
		sqliteConstraint   = 19
		sqliteConstraintPK = 1555
	)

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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	r, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	if len(r) != 3 || r[2].GetE().GetError() == "" {
		t.Fatalf("expected constraint error, got %s", asJSON(r))
	}
	if e := r[2].GetE().GetErrorV2(); e.GetMessage() != r[2].GetE().GetError() || e.GetSqlite().GetCode() != sqliteConstraint || e.GetSqlite().GetExtendedCode() != sqliteConstraintPK {
		t.Fatalf("unexpected execute error codes: %v", e)
	}

	qr := queryRequestFromString("SELECT * FROM nonexistent", false, false, false)
	rows, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if len(rows) != 1 || rows[0].GetError() == "" {
		t.Fatalf("expected query error, got %s", asJSON(rows))
	}
	if e := rows[0].GetErrorV2(); e.GetMessage() != rows[0].GetError() || e.GetSqlite().GetCode() != sqliteError {
		t.Fatalf("unexpected query error codes: %v", e)
	}

	eqr := executeQueryRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`SELECT * FROM nonexistent`,
	}, proto.ConsistencyLevel_WEAK, false, false, false)
	r, _, _, err = s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to execute request on single node: %s", err.Error())
	}
	if len(r) != 2 {
		t.Fatalf("expected two results, got %s", asJSON(r))
	}
	if e := r[0].GetE().GetErrorV2(); e.GetSqlite().GetCode() != sqliteConstraint || e.GetSqlite().GetExtendedCode() != sqliteConstraintPK {
		t.Fatalf("unexpected request execute error codes: %v", e)
	}
	// The missing table fails the read-only check before the statement
	// runs, so the Request path reports it as an execute error.
	if e := r[1].GetE().GetErrorV2(); e.GetSqlite().GetCode() != sqliteError {
		t.Fatalf("unexpected request query error codes: %v", e)
	}
}

// Test_SingleNodeRequest_Linearizable verifies that
// linearizable read-only requests after a write in the same term skip the no-op.
func Test_SingleNodeRequest_Linearizable(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// A request containing writes already goes through Raft.
	write := executeQueryRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`SELECT * FROM foo`,
	}, proto.ConsistencyLevel_LINEARIZABLE, false, false, false)
	if _, _, idx, err := s.Request(t.Context(), write); err != nil || idx == 0 {
		t.Fatalf("expected a committed mixed request, got index %d, error %v", idx, err)
	}
	if got := s.numNoops.Load(); got != 0 {
		t.Fatalf("mixed request applied %d unnecessary no-ops", got)
	}

	eqr := executeQueryRequestFromString("SELECT * FROM foo", proto.ConsistencyLevel_LINEARIZABLE, false, false, false)
	r, _, idx, err := s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to perform linearizable request on single node: %s", err.Error())
	}
	if idx != 0 {
		t.Fatalf("read-only request went through Raft at index %d", idx)
	}
	if r[0].GetQ() == nil {
		t.Fatalf("expected query result, got %v", r[0])
	}
	if exp, got := `["id","name"]`, asJSON(r[0].GetQ().Columns); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].GetQ().Values); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
	if got := s.numNoops.Load(); got != 0 {
		t.Fatalf("expected zero no-ops after a write, got %d", got)
	}

	r, _, _, err = s.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to perform linearizable request on single node: %s", err.Error())
	}
	if r[0].GetQ() == nil {
		t.Fatalf("expected query result, got %v", r[0])
	}
	if exp, got := `["id","name"]`, asJSON(r[0].GetQ().Columns); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].GetQ().Values); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
	if got := s.numNoops.Load(); got != 0 {
		t.Fatalf("expected zero no-ops after a write, got %d", got)
	}
}

// Test_SingleNodeExecuteQueryTx tests that a Store correctly responds to a simple
// Execute and Query request, when the request is wrapped in a transaction.
func Test_SingleNodeExecuteQueryTx(t *testing.T) {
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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, true)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, true, false)
	var r []*proto.QueryRows

	qr.Level = proto.ConsistencyLevel_NONE
	_, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}

	qr.Level = proto.ConsistencyLevel_WEAK
	_, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}

	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeExecuteQueryQualify tests that a Store correctly responds to a simple
// Execute and Query request, with qualified column names requested.
func Test_SingleNodeExecuteQueryQualify(t *testing.T) {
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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, true)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, true)
	var r []*proto.QueryRows
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}

	if exp, got := `["foo.id","foo.name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNode_TimeReadRouting verifies that only strong requests
// use the pinned time when reading through the write connection.
func Test_SingleNode_TimeReadRouting(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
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
	ctx := context.Background()

	for _, level := range []proto.ConsistencyLevel{
		proto.ConsistencyLevel_NONE, proto.ConsistencyLevel_WEAK,
		proto.ConsistencyLevel_LINEARIZABLE, proto.ConsistencyLevel_STRONG, proto.ConsistencyLevel_AUTO,
	} {
		for _, tx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%t", level, tx), func(t *testing.T) {
				const query = "SELECT datetime('now') = '2001-09-09 01:46:40'"
				stamp := &proto.Timestamp{UnixNano: time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC).UnixNano()}
				req := &proto.Request{
					Transaction: tx,
					PinTime:     true,
					Statements:  []*proto.Statement{{Sql: query, Timestamp: stamp}},
				}
				// Queries always use a reader, even at strong consistency and
				// even if an internal caller sets PinTime explicitly.
				rows, _, _, err := s.Query(ctx, &proto.QueryRequest{Request: req, Level: level, LinearizableTimeout: int64(5 * time.Second)})
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].Error != "" || asJSON(rows[0].Values) != `[[0]]` {
					t.Fatalf("query unexpectedly used pinned time: %v", rows)
				}

				results, nRW, index, err := s.Request(ctx, &proto.ExecuteQueryRequest{Request: req, Level: level, LinearizableTimeout: int64(5 * time.Second)})
				if err != nil {
					t.Fatal(err)
				}
				want := `[[0]]`
				if level == proto.ConsistencyLevel_STRONG {
					want = `[[1]]`
					if index == 0 {
						t.Fatal("strong request did not go through Raft")
					}
				} else if index != 0 {
					t.Fatal("read-only request unexpectedly went through Raft")
				}
				if nRW != 0 || len(results) != 1 || results[0].GetQ() == nil || results[0].GetQ().Error != "" || asJSON(results[0].GetQ().Values) != want {
					t.Fatalf("unexpected request time: got %v, want %s", results, want)
				}
			})
		}
	}
}

// Test_SingleNodeRequest tests simple requests that contain both
// queries and execute statements.
func Test_SingleNodeRequest(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	tests := []struct {
		stmts       []string
		expected    string
		associative bool
	}{
		{
			stmts:    []string{},
			expected: `[]`,
		},
		{
			stmts: []string{
				`SELECT * FROM foo`,
			},
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`,
		},
		{
			stmts: []string{
				`INSERT INTO foo(id, name) VALUES(1234, "dana")`,
				`INSERT INTO foo(id, name) VALUES(5678, "bob")`,
			},
			expected: `[{"last_insert_id":1234,"rows_affected":1},{"last_insert_id":5678,"rows_affected":1}]`,
		},
		{
			stmts: []string{
				`SELECT * FROM foo WHERE name='fiona'`,
				`INSERT INTO foo(id, name) VALUES(66, "declan")`,
			},
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]},{"last_insert_id":66,"rows_affected":1}]`,
		},
		{
			stmts: []string{
				`INSERT INTO foo(id, name) VALUES(77, "fiona")`,
				`SELECT COUNT(*) FROM foo`,
			},
			expected: `[{"last_insert_id":77,"rows_affected":1},{"columns":["COUNT(*)"],"types":["integer"],"values":[[5]]}]`,
		},
		{
			stmts: []string{
				`INSERT INTO foo(id, name) VALUES(88, "fiona")`,
				`nonsense SQL`,
				`SELECT COUNT(*) FROM foo WHERE name='fiona'`,
				`SELECT * FROM foo WHERE name='declan'`,
			},
			expected:    `[{"last_insert_id":88,"rows_affected":1,"rows":null},{"error":"near \"nonsense\": syntax error","error_v2":{"message":"near \"nonsense\": syntax error","sqlite":{"code":1,"extended_code":1}}},{"types":{"COUNT(*)":"integer"},"rows":[{"COUNT(*)":3}]},{"types":{"id":"integer","name":"text"},"rows":[{"id":66,"name":"declan"}]}]`,
			associative: true,
		},
	}

	for _, tt := range tests {
		eqr := executeQueryRequestFromStrings(tt.stmts, proto.ConsistencyLevel_WEAK, false, false, false)
		r, _, _, err := s.Request(context.Background(), eqr)
		if err != nil {
			t.Fatalf("failed to execute request on single node: %s", err.Error())
		}

		var exp string
		var got string
		if tt.associative {
			exp, got = tt.expected, asJSONAssociative(r)
		} else {
			exp, got = tt.expected, asJSON(r)
		}
		if exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

// Test_SingleNodeRequestTx tests simple requests that contain both
// queries and execute statements, when wrapped in a transaction.
func Test_SingleNodeRequestTx(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	tests := []struct {
		stmts    []string
		expected string
		tx       bool
	}{
		{
			stmts:    []string{},
			expected: `[]`,
		},
		{
			stmts: []string{
				`INSERT INTO foo(id, name) VALUES(1, "declan")`,
				`SELECT * FROM foo`,
			},
			expected: `[{"last_insert_id":1,"rows_affected":1},{"columns":["id","name"],"types":["integer","text"],"values":[[1,"declan"]]}]`,
		},
		{
			stmts: []string{
				`INSERT INTO foo(id, name) VALUES(2, "fiona")`,
				`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
				`SELECT COUNT(*) FROM foo`,
			},
			expected: `[{"last_insert_id":2,"rows_affected":1},{"error":"UNIQUE constraint failed: foo.id","error_v2":{"message":"UNIQUE constraint failed: foo.id","sqlite":{"code":19,"extended_code":1555}}}]`,
			tx:       true,
		},
		{
			// Since the above transaction should be rolled back, there will be only one row in the table.
			stmts: []string{
				`SELECT COUNT(*) FROM foo`,
			},
			expected: `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1]]}]`,
		},
	}

	for _, tt := range tests {
		eqr := executeQueryRequestFromStrings(tt.stmts, proto.ConsistencyLevel_WEAK, false, tt.tx, false)
		r, _, _, err := s.Request(context.Background(), eqr)
		if err != nil {
			t.Fatalf("failed to execute request on single node: %s", err.Error())
		}

		if exp, got := tt.expected, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

// Test_SingleNodeRequestParameters tests simple requests that contain
// parameters.
func Test_SingleNodeRequestParameters(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	defer s.Close(true)
	_, err := s.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err = s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	tests := []struct {
		request  *proto.ExecuteQueryRequest
		expected string
	}{
		{
			request: &proto.ExecuteQueryRequest{
				Request: &proto.Request{
					Statements: []*proto.Statement{
						{
							Sql: "SELECT * FROM foo WHERE id = ?",
							Parameters: []*proto.Parameter{
								{
									Value: &proto.Parameter_I{
										I: 1,
									},
								},
							},
						},
					},
				},
			},
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`,
		},
		{
			request: &proto.ExecuteQueryRequest{
				Request: &proto.Request{
					Statements: []*proto.Statement{
						{
							Sql: "SELECT * FROM foo WHERE id IN (?, ?)",
							Parameters: []*proto.Parameter{
								{
									Value: &proto.Parameter_I{
										I: 1,
									},
								},
								{
									Value: &proto.Parameter_I{
										I: 2,
									},
								},
							},
						},
					},
				},
			},
			expected: `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`,
		},
		{
			request: &proto.ExecuteQueryRequest{
				Request: &proto.Request{
					Statements: []*proto.Statement{
						{
							Sql: "SELECT * FROM foo WHERE id IN (?, ?)",
							Parameters: []*proto.Parameter{
								{
									Value: &proto.Parameter_I{
										I: 2,
									},
								},
								{
									Value: &proto.Parameter_I{
										I: 3,
									},
								},
							},
						},
					},
				},
			},
			expected: `[{"columns":["id","name"],"types":["integer","text"]}]`,
		},
		{
			request: &proto.ExecuteQueryRequest{
				Request: &proto.Request{
					Statements: []*proto.Statement{
						{
							Sql: "SELECT id FROM foo WHERE name = :qux",
							Parameters: []*proto.Parameter{
								{
									Value: &proto.Parameter_S{
										S: "fiona",
									},
									Name: "qux",
								},
							},
						},
					},
				},
			},
			expected: `[{"columns":["id"],"types":["integer"],"values":[[1]]}]`,
		},
	}

	for _, tt := range tests {
		r, _, _, err := s.Request(context.Background(), tt.request)
		if err != nil {
			t.Fatalf("failed to execute request on single node: %s", err.Error())
		}

		if exp, got := tt.expected, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

// Test_SingleNodeFK tests that basic foreign-key related functionality works.
func Test_SingleNodeFK(t *testing.T) {
	s, ln := mustNewStoreFK(t)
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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`CREATE TABLE bar (fooid INTEGER NOT NULL PRIMARY KEY, FOREIGN KEY(fooid) REFERENCES foo(id))`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	res, _, _ := s.Execute(context.Background(), executeRequestFromString("INSERT INTO bar(fooid) VALUES(1)", false, false))
	if got, exp := asJSON(res), `[{"error":"FOREIGN KEY constraint failed","error_v2":{"message":"FOREIGN KEY constraint failed","sqlite":{"code":19,"extended_code":787}}}]`; exp != got {
		t.Fatalf("unexpected results for execute\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeOnDiskFileExecuteQuery tests that various read-consistency
// levels work as expected.
func Test_SingleNodeOnDiskFileExecuteQuery(t *testing.T) {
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

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Every query should return the same results, so use a function for the check.
	check := func(r []*proto.QueryRows) {
		if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
		if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	check(r)

	qr = queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_WEAK
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	check(r)

	qr = queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	check(r)

	qr = queryRequestFromString("SELECT * FROM foo", false, true, false)
	qr.Timings = true
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	check(r)

	qr = queryRequestFromString("SELECT * FROM foo", true, false, false)
	qr.Request.Transaction = true
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	check(r)
}

// Test_SingleNodeExecuteQueryFreshness tests that freshness is ignored on the Leader.
func Test_SingleNodeExecuteQueryFreshness(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s0.Close(true)
	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, idx, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	testPoll(t, func() bool {
		return idx <= s0.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
	qr.Freshness = mustParseDuration("1ns").Nanoseconds()
	r, _, _, err := s0.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query leader node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	rr := executeQueryRequestFromString("SELECT * FROM foo", proto.ConsistencyLevel_NONE,
		false, false, false)
	rr.Freshness = mustParseDuration("1ns").Nanoseconds()
	eqr, _, _, err := s0.Request(context.Background(), rr)
	if err != nil {
		t.Fatalf("failed to query leader node: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(eqr); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeBackupText tests that a Store correctly backs up its data
// in text format.
func Test_SingleNodeBackupText(t *testing.T) {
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

	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	s.logger.Printf("backup file is %s", f.Name())

	if n, err := s.Backup(context.Background(), backupRequestSQL(true), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	} else if fi, err := f.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}

	// Check the backed up data
	bkp, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("Backup Failed: unable to read backup file, %s", err.Error())
	}
	if ret := bytes.Compare(bkp, []byte(dump)); ret != 0 {
		t.Fatalf("Backup Failed: backup bytes are not same")
	}
}

// Test_SingleNodeBackupDelete tests that requesting a DELETE-formatted
// backup works as expected.
func Test_SingleNodeBackupDelete(t *testing.T) {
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

	// Test uncompressed DELETE format backup
	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-delete-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()

	if n, err := s.Backup(context.Background(), backupRequestDelete(true, false, false), f); err != nil {
		t.Fatalf("DELETE backup failed %s", err.Error())
	} else if fi, err := f.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}

	// Check that the backup file is a valid SQLite database
	f.Seek(0, 0)
	header := make([]byte, 20) // Need at least 20 bytes for DELETE mode check
	if _, err := f.Read(header); err != nil {
		t.Fatalf("failed to read backup file header: %s", err.Error())
	}
	if !db.IsValidSQLiteData(header) {
		t.Fatalf("backup file is not a valid SQLite database")
	}

	// Check that the backup file is in DELETE mode
	if !db.IsDELETEModeEnabled(header) {
		t.Fatalf("backup file is not in DELETE mode")
	}

	// Test compressed DELETE format backup
	gzf, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-delete-gz-")
	if err != nil {
		t.Fatalf("Compressed backup Failed: unable to create temp file, %s", err.Error())
	}
	defer gzf.Close()

	if n, err := s.Backup(context.Background(), backupRequestDelete(true, false, true), gzf); err != nil {
		t.Fatalf("Compressed DELETE backup failed %s", err.Error())
	} else if fi, err := gzf.Stat(); err != nil {
		t.Fatalf("failed to stat backup file: %s", err)
	} else if int64(n) != fi.Size() {
		t.Fatalf("backup byte count: got %d, want %d", n, fi.Size())
	}

	// Verify the compressed backup can be decompressed and is valid
	guzf, err := rarchive.Gunzip(gzf.Name())
	if err != nil {
		t.Fatalf("Failed to gunzip DELETE backup file %s", err.Error())
	}
	defer func() {
		if err := fsutil.Remove(guzf); err != nil {
			t.Errorf("failed to remove gunzipped file: %s", err.Error())
		}
	}()

	guzData, err := os.ReadFile(guzf)
	if err != nil {
		t.Fatalf("failed to read gunzipped DELETE backup: %s", err.Error())
	}
	if len(guzData) < 20 {
		t.Fatalf("gunzipped DELETE backup file is too short: %d bytes", len(guzData))
	}
	if !db.IsValidSQLiteData(guzData[:16]) {
		t.Fatalf("gunzipped DELETE backup file is not a valid SQLite database")
	}
	if !db.IsDELETEModeEnabled(guzData[:20]) {
		t.Fatalf("gunzipped DELETE backup file is not in DELETE mode")
	}
}

// Test_SingleNodeBackupSingleTable tests that backing up a single table works.
func Test_SingleNodeBackupSingleTable(t *testing.T) {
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

	// Create two tables
	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE foo (id integer not null primary key, name text);
INSERT INTO "foo" VALUES(1,'fiona');
CREATE TABLE bar (id integer not null primary key, age integer);
INSERT INTO "bar" VALUES(1,25);
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load dump: %s", err.Error())
	}

	// Backup only the 'foo' table
	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-single-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	s.logger.Printf("backup file is %s", f.Name())

	if _, err := s.Backup(context.Background(), backupRequestSQLWithTables(true, []string{"foo"}), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	}

	// Check the backed up data contains only foo table
	bkp, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("Backup Failed: unable to read backup file, %s", err.Error())
	}
	backupStr := string(bkp)
	if !strings.Contains(backupStr, "CREATE TABLE foo") {
		t.Fatalf("Backup should contain foo table")
	}
	if !strings.Contains(backupStr, "INSERT INTO \"foo\" VALUES(1,'fiona')") {
		t.Fatalf("Backup should contain foo table data")
	}
	if strings.Contains(backupStr, "CREATE TABLE bar") {
		t.Fatalf("Backup should not contain bar table")
	}
	if strings.Contains(backupStr, "INSERT INTO \"bar\"") {
		t.Fatalf("Backup should not contain bar table data")
	}
}

// Test_SingleNodeBackupTwoTables tests that backing up two specific tables works.
func Test_SingleNodeBackupTwoTables(t *testing.T) {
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

	// Create three tables
	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE foo (id integer not null primary key, name text);
INSERT INTO "foo" VALUES(1,'fiona');
CREATE TABLE bar (id integer not null primary key, age integer);
INSERT INTO "bar" VALUES(1,25);
CREATE TABLE baz (id integer not null primary key, city text);
INSERT INTO "baz" VALUES(1,'vancouver');
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load dump: %s", err.Error())
	}

	// Backup only the 'foo' and 'bar' tables
	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-two-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	s.logger.Printf("backup file is %s", f.Name())

	if _, err := s.Backup(context.Background(), backupRequestSQLWithTables(true, []string{"foo", "bar"}), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	}

	// Check the backed up data contains only foo and bar tables
	bkp, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("Backup Failed: unable to read backup file, %s", err.Error())
	}
	backupStr := string(bkp)
	if !strings.Contains(backupStr, "CREATE TABLE foo") {
		t.Fatalf("Backup should contain foo table")
	}
	if !strings.Contains(backupStr, "INSERT INTO \"foo\" VALUES(1,'fiona')") {
		t.Fatalf("Backup should contain foo table data")
	}
	if !strings.Contains(backupStr, "CREATE TABLE bar") {
		t.Fatalf("Backup should contain bar table")
	}
	if !strings.Contains(backupStr, "INSERT INTO \"bar\" VALUES(1,25)") {
		t.Fatalf("Backup should contain bar table data")
	}
	if strings.Contains(backupStr, "CREATE TABLE baz") {
		t.Fatalf("Backup should not contain baz table")
	}
	if strings.Contains(backupStr, "INSERT INTO \"baz\"") {
		t.Fatalf("Backup should not contain baz table data")
	}
}

// Test_SingleNodeBackupNonExistentTable tests that backing up a non-existent table works gracefully.
func Test_SingleNodeBackupNonExistentTable(t *testing.T) {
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

	// Create one table
	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE foo (id integer not null primary key, name text);
INSERT INTO "foo" VALUES(1,'fiona');
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load dump: %s", err.Error())
	}

	// Try to backup a non-existent table
	f, err := os.CreateTemp(t.TempDir(), "rqlite-baktest-nonexistent-")
	if err != nil {
		t.Fatalf("Backup Failed: unable to create temp file, %s", err.Error())
	}
	defer f.Close()
	s.logger.Printf("backup file is %s", f.Name())

	if _, err := s.Backup(context.Background(), backupRequestSQLWithTables(true, []string{"nonexistent"}), f); err != nil {
		t.Fatalf("Backup failed %s", err.Error())
	}

	// Check the backed up data should contain minimal dump structure but no tables
	bkp, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("Backup Failed: unable to read backup file, %s", err.Error())
	}
	backupStr := string(bkp)
	if !strings.Contains(backupStr, "PRAGMA foreign_keys=OFF") {
		t.Fatalf("Backup should contain PRAGMA statement")
	}
	if !strings.Contains(backupStr, "BEGIN TRANSACTION") {
		t.Fatalf("Backup should contain BEGIN TRANSACTION")
	}
	if !strings.Contains(backupStr, "COMMIT") {
		t.Fatalf("Backup should contain COMMIT")
	}
	if strings.Contains(backupStr, "CREATE TABLE") {
		t.Fatalf("Backup should not contain any CREATE TABLE statements")
	}
	if strings.Contains(backupStr, "INSERT INTO") {
		t.Fatalf("Backup should not contain any INSERT statements")
	}
}

// Test_SingleNodeSingleCommandTrigger tests that a SQLite trigger works.
func Test_SingleNodeSingleCommandTrigger(t *testing.T) {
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
CREATE TABLE foo (id integer primary key asc, name text);
INSERT INTO "foo" VALUES(1,'bob');
INSERT INTO "foo" VALUES(2,'alice');
INSERT INTO "foo" VALUES(3,'eve');
CREATE TABLE bar (nameid integer, age integer);
INSERT INTO "bar" VALUES(1,44);
INSERT INTO "bar" VALUES(2,46);
INSERT INTO "bar" VALUES(3,8);
CREATE VIEW foobar as select name as Person, Age as age from foo inner join bar on foo.id == bar.nameid;
CREATE TRIGGER new_foobar instead of insert on foobar begin insert into foo (name) values (new.Person); insert into bar (nameid, age) values ((select id from foo where name == new.Person), new.Age); end;
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load dump with trigger: %s", err.Error())
	}

	// Check that the VIEW and TRIGGER are OK by using both.
	er := executeRequestFromString("INSERT INTO foobar VALUES('jason', 16)", false, true)
	r, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to insert into view on single node: %s", err.Error())
	}
	if exp, got := int64(3), r[0].GetE().GetLastInsertId(); exp != got {
		t.Fatalf("unexpected results for query\nexp: %d\ngot: %d", exp, got)
	}
}

// Test_SingleNodeLoadText tests that a Store correctly loads data in SQL
// text format.
func Test_SingleNodeLoadText(t *testing.T) {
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

	// Check that data were loaded correctly.
	qr := queryRequestFromString("SELECT * FROM foo", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeLoadTextNoStatements tests that a Store correctly loads data in SQL
// text format, when there are no statements.
func Test_SingleNodeLoadTextNoStatements(t *testing.T) {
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
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load dump with no commands: %s", err.Error())
	}
}

// Test_SingleNodeLoadTextEmpty tests that a Store correctly loads data in SQL
// text format, when the text is empty.
func Test_SingleNodeLoadTextEmpty(t *testing.T) {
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

	dump := ``
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load empty dump: %s", err.Error())
	}
}

// Test_SingleNodeLoadTextChinook tests loading and querying of the Chinook DB.
func Test_SingleNodeLoadTextChinook(t *testing.T) {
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

	_, _, err := s.Execute(context.Background(), executeRequestFromString(chinook.DB, false, false))
	if err != nil {
		t.Fatalf("failed to load chinook dump: %s", err.Error())
	}

	// Check that data were loaded correctly.

	qr := queryRequestFromString("SELECT count(*) FROM track", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[3503]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	qr = queryRequestFromString("SELECT count(*) FROM album", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[347]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	qr = queryRequestFromString("SELECT count(*) FROM artist", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[275]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_SingleNodeLoadBinary tests that a Store correctly loads data in SQLite
// binary format from a file.
func Test_SingleNodeLoadBinary(t *testing.T) {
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

	// Load a dataset, to check it's erased by the SQLite file load.
	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE bar (id integer not null primary key, name text);
INSERT INTO "bar" VALUES(1,'declan');
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load simple dump: %s", err.Error())
	}

	// Check that data were loaded correctly.
	qr := queryRequestFromString("SELECT * FROM bar", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"declan"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	err = s.Load(context.Background(), loadRequestFromFile(filepath.Join("testdata", "load.sqlite")))
	if err != nil {
		t.Fatalf("failed to load SQLite file: %s", err.Error())
	}

	// Loading a database should mark that the snapshot store needs a Full Snapshot
	dn, err := s.snapshotStore.DueNext()
	if err != nil {
		t.Fatalf("failed to check snapshot due next: %s", err.Error())
	}
	if dn != snapshot.Full {
		t.Fatalf("expected full snapshot due next, got %s", dn)
	}

	// Check that data were loaded correctly.
	qr = queryRequestFromString("SELECT * FROM foo WHERE id=2", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[2,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	qr = queryRequestFromString("SELECT count(*) FROM foo", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[3]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Check preexisting data is gone.
	qr = queryRequestFromString("SELECT * FROM bar", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `{"error":"no such table: bar","error_v2":{"message":"no such table: bar","sqlite":{"code":1,"extended_code":1}}}`, asJSON(r[0]); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SingleNodeLoad_SQLFail(t *testing.T) {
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
CREATE TABLE bar (id integer not null primary key, name text);
INSERT INTO "bar" VALUES(1,'declan');
INSERT INTO "bar" VALUES(1,'fiona');
COMMIT;
`
	er := executeRequestFromString(dump, false, false)
	er.Request.RollbackOnError = true
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to load simple dump: %s", err.Error())
	}

	// Check that data were loaded correctly.
	qr := queryRequestFromString("SELECT * FROM bar", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `[{"error":"no such table: bar","error_v2":{"message":"no such table: bar","sqlite":{"code":1,"extended_code":1}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Check that the transaction was rolled back by trying to start a new transaction.
	// It should succeed.
	er = executeRequestFromString("BEGIN TRANSACTION; COMMIT;", false, false)
	rer, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to start new transaction after SQL error: %s", err.Error())
	}
	if asJSON(rer) != `[{}]` {
		t.Fatalf("expected no results after starting new transaction, got %s", asJSON(rer))
	}

}

func Test_SingleNodeAutoRestore(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	path := mustCopyFileToTempFile(t, filepath.Join("testdata", "load.sqlite"))
	if err := s.SetRestorePath(path); err != nil {
		t.Fatalf("failed to set restore path: %s", err.Error())
	}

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

	testPoll(t, s.Ready, 100*time.Millisecond, 2*time.Second)
	qr := queryRequestFromString("SELECT * FROM foo WHERE id=2", false, true, false)
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[2,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SingleNodeSetRestoreFailStoreOpen(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)

	path := mustCopyFileToTempFile(t, filepath.Join("testdata", "load.sqlite"))
	if err := s.SetRestorePath(path); err == nil {
		t.Fatalf("expected error setting restore path on open store")
	}
}

func Test_SingleNodeSetRestoreFailBadFile(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)

	path := mustCreateTempFile(t)
	os.WriteFile(path, []byte("not valid SQLite data"), 0644)
	if err := s.SetRestorePath(path); err == nil {
		t.Fatalf("expected error setting restore path with invalid file")
	}
}

// Test_SingleNodeBoot tests that a Store correctly boots from SQLite data.
func Test_SingleNodeBoot(t *testing.T) {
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

	// Load a dataset, to check it's erased by the SQLite file load.
	dump := `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE bar (id integer not null primary key, name text);
INSERT INTO "bar" VALUES(1,'declan');
COMMIT;
`
	_, _, err := s.Execute(context.Background(), executeRequestFromString(dump, false, false))
	if err != nil {
		t.Fatalf("failed to load simple dump: %s", err.Error())
	}

	// Check that data were loaded correctly.
	qr := queryRequestFromString("SELECT * FROM bar", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"declan"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	f, err := os.Open(filepath.Join("testdata", "load.sqlite"))
	if err != nil {
		t.Fatalf("failed to open SQLite file: %s", err.Error())
	}
	defer f.Close()

	// Load the SQLite file in bypass mode, check that the right number
	// of snapshots were created, and that the right amount of data was
	// loaded.
	numSnapshots := s.numSnapshots.Load()
	n, err := s.ReadFrom(f)
	if err != nil {
		t.Fatalf("failed to load SQLite file via Reader: %s", err.Error())
	}
	sz := mustFileSize(filepath.Join("testdata", "load.sqlite"))
	if n != sz {
		t.Fatalf("expected %d bytes to be read, got %d", sz, n)
	}
	if s.numSnapshots.Load() != numSnapshots+1 {
		t.Fatalf("expected 1 extra snapshot, got %d", s.numSnapshots.Load())
	}

	// Check that data were loaded correctly.
	qr = queryRequestFromString("SELECT * FROM foo WHERE id=2", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[2,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	qr = queryRequestFromString("SELECT count(*) FROM foo", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[3]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Check preexisting data is gone.
	qr = queryRequestFromString("SELECT * FROM bar", false, true, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `{"error":"no such table: bar","error_v2":{"message":"no such table: bar","sqlite":{"code":1,"extended_code":1}}}`, asJSON(r[0]); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Confirm that after restarting the Store, the data still looks good.
	if err := s.Close(true); err != nil {
		t.Fatalf("failed to close store: %s", err.Error())
	}
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	qr = queryRequestFromString("SELECT count(*) FROM foo", false, true, false)
	r, _, _, err = s.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[3]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

}

func Test_SingleNodeBoot_InvalidFail_WALOK(t *testing.T) {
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

	// Ensure WAL SQLite data is not accepted.
	b := make([]byte, 1024)
	mustReadRandom(b)
	r := bytes.NewReader(b)
	if _, err := s.ReadFrom(r); err == nil {
		t.Fatalf("expected error reading from invalid SQLite file")
	}

	// Ensure WAL-enabled SQLite file is accepted.
	f, err := os.Open(filepath.Join("testdata", "wal-enabled.sqlite"))
	if err != nil {
		t.Fatalf("failed to open SQLite file: %s", err.Error())
	}
	defer f.Close()
	if _, err := s.ReadFrom(f); err != nil {
		t.Fatalf("error reading from WAL-enabled SQLite file")
	}
}

func Test_SingleNodeSelfJoinNoChangeOK(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s0.Close(true)

	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Self-join should not be a problem. It should just be ignored.
	err := s0.Join(joinRequest(s0.ID(), s0.Addr(), true))
	if err != nil {
		t.Fatalf("received error for non-changing self-join")
	}
	if got, exp := s0.numIgnoredJoins, 1; got != exp {
		t.Fatalf("wrong number of ignored joins, exp %d, got %d", exp, got)
	}
}

func Test_SingleNodeStepdown(t *testing.T) {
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

	// Tell leader to step down. Should fail as there is no other node available.
	if err := s.Stepdown(true, ""); err == nil {
		t.Fatalf("single node stepped down OK")
	}
}

func Test_SingleNodeStepdown_InvalidID(t *testing.T) {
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

	// Tell leader to step down with invalid node ID. Should fail with proper error.
	invalidID := "nonexistent-node"
	err := s.Stepdown(true, invalidID)
	if err == nil {
		t.Fatalf("stepdown with invalid node ID should have failed")
	}
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound, got %v", err)
	}
}

func Test_SingleNodeStepdown_NoWaitOK(t *testing.T) {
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

	// Tell leader to step down without waiting.
	if err := s.Stepdown(false, ""); err != nil {
		t.Fatalf("single node reported error stepping down even when told not to wait")
	}
}

func Test_SingleNodeWaitForRemove(t *testing.T) {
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

	// Should time out waiting for removal of ourselves
	err := s.WaitForRemoval(s.ID(), time.Second)
	// if err is nil then fail the test
	if err == nil {
		t.Fatalf("no error waiting for removal of nonexistent node")
	}
	if !errors.Is(err, ErrWaitForRemovalTimeout) {
		t.Fatalf("waiting for removal resulted in wrong error: %s", err.Error())
	}

	// should be no error waiting for removal of nonexistent node
	err = s.WaitForRemoval("nonexistent-node", time.Second)
	if err != nil {
		t.Fatalf("error waiting for removal of nonexistent node: %s", err.Error())
	}
}

// Test_SingleNodeDemote tests that a single-node cluster refuses to demote
// a node which is not a member, and refuses to demote its only voter.
func Test_SingleNodeDemote(t *testing.T) {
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

	// Demoting a node that isn't in the cluster should fail.
	err := s.Demote(context.Background(), demoteNodeRequest("nonexistent-node"))
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound demoting nonexistent node, got: %v", err)
	}

	// Demoting the only voter would leave the cluster without any voters,
	// so Raft must refuse it.
	if err := s.Demote(context.Background(), demoteNodeRequest(s.ID())); err == nil {
		t.Fatalf("expected error demoting the only voter in the cluster")
	}
	v, err := s.IsVoter()
	if err != nil {
		t.Fatalf("failed to get voter status: %s", err.Error())
	}
	if !v {
		t.Fatalf("node should still be a voter")
	}

	// A canceled context should be rejected before anything else happens.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Demote(ctx, demoteNodeRequest(s.ID())); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

// Test_SingleNodePromote tests that a single-node cluster refuses to promote
// a node which is not a member, and ignores promotion of an existing voter.
func Test_SingleNodePromote(t *testing.T) {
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

	// Promoting a node that isn't in the cluster should fail.
	err := s.Promote(context.Background(), promoteNodeRequest("nonexistent-node"))
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound promoting nonexistent node, got: %v", err)
	}

	// Promoting a node which is already a voter is a no-op.
	if err := s.Promote(context.Background(), promoteNodeRequest(s.ID())); err != nil {
		t.Fatalf("unexpected error promoting existing voter: %s", err.Error())
	}
	v, err := s.IsVoter()
	if err != nil {
		t.Fatalf("failed to get voter status: %s", err.Error())
	}
	if !v {
		t.Fatalf("node should still be a voter")
	}

	// A canceled context should be rejected before anything else happens.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Promote(ctx, promoteNodeRequest(s.ID())); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

// Test_SingleNodeNoop verifies that an applied no-op satisfies the
// current term's requirement for subsequent linearizable reads.
func Test_SingleNodeNoop(t *testing.T) {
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

	// An invalid UTF-8 ID cannot be encoded as a protobuf string.
	if f, err := s.Noop("\xff"); err == nil || f != nil {
		t.Fatalf("expected an encoding error and no future, got %v, %v", err, f)
	}

	af, err := s.Noop("1")
	if err != nil {
		t.Fatalf("failed to write noop command: %s", err.Error())
	}
	if af.Error() != nil {
		t.Fatalf("expected nil apply future error")
	}
	qr := queryRequestFromString("SELECT 1", false, false, false)
	qr.Level = proto.ConsistencyLevel_LINEARIZABLE
	if _, _, _, err := s.Query(t.Context(), qr); err != nil {
		t.Fatal(err)
	}
	if got := s.numNoops.Load(); got != 1 {
		t.Fatalf("expected the query to reuse the existing no-op, got %d no-ops", got)
	}
}

func Test_IsLeader(t *testing.T) {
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

	if !s.IsLeader() {
		t.Fatalf("single node is not leader!")
	}
	if !s.HasLeader() {
		t.Fatalf("single node does not have leader!")
	}
}

func Test_IsVoter(t *testing.T) {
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

	v, err := s.IsVoter()
	if err != nil {
		t.Fatalf("failed to check if single node is a voter: %s", err.Error())
	}
	if !v {
		t.Fatalf("single node is not a voter!")
	}
}

func Test_VerifyLeader(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()

	if err := s.VerifyLeader(); err != ErrNotOpen {
		t.Fatalf("expected error verifying leader on closed store")
	}

	if err := s.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s.Close(true)
	if err := s.VerifyLeader(); err == nil {
		t.Fatalf("expected error verifying leader on non-bootstrapped store")
	}

	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if err := s.VerifyLeader(); err != nil {
		t.Fatalf("failed to verify leader with boostrapped store: %s", err.Error())
	}
}

// Test_RWROCount verifies that requests count EXPLAIN as a read and
// count writes with RETURNING and statements that fail to prepare as writes.
func Test_RWROCount(t *testing.T) {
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

	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	tests := []struct {
		name  string
		stmts []string
		expRW int
		expRO int
	}{
		{
			name:  "Empty SQL",
			stmts: []string{""},
		},
		{
			name:  "Junk SQL",
			stmts: []string{"asdkflj asgkdj"},
			expRW: 1,
		},
		{
			name:  "CREATE TABLE statement, already exists",
			stmts: []string{"CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"},
			expRW: 1,
		},
		{
			name:  "Single INSERT",
			stmts: []string{"INSERT INTO foo(id, name) VALUES(1, 'fiona')"},
			expRW: 1,
		},
		{
			name:  "EXPLAIN writes and write with RETURNING",
			stmts: []string{"EXPLAIN DELETE FROM foo", "EXPLAIN QUERY PLAN UPDATE foo SET name = ?", "DELETE FROM foo RETURNING id"},
			expRO: 2,
			expRW: 1,
		},
		{
			name:  "EXPLAIN with existing table",
			stmts: []string{"EXPLAIN DELETE FROM foo"},
			expRW: 0,
			expRO: 1,
		},
		{
			name:  "EXPLAIN with missing table",
			stmts: []string{"EXPLAIN DELETE FROM nonexistent"},
			// The missing table prevents SQLite from preparing the statement,
			// so IsExplain() is unavailable. RORWCount conservatively counts
			// preparation failures as writes.
			expRW: 1,
		},
		{
			name:  "Single INSERT, nonexistent table",
			stmts: []string{"INSERT INTO qux(id, name) VALUES(1, 'fiona')"},
			expRW: 1,
		},
		{
			name:  "Single SELECT",
			stmts: []string{"SELECT * FROM foo"},
			expRO: 1,
		},
		{
			name:  "Single SELECT from nonexistent table",
			stmts: []string{"SELECT * FROM qux"},
			expRW: 1, // Yeah, this is unfortunate, but it's how SQLite works.
		},
		{
			name:  "Double SELECT",
			stmts: []string{"SELECT * FROM foo", "SELECT * FROM foo WHERE id = 1"},
			expRO: 2,
		},
		{
			name:  "Mix queries and executes",
			stmts: []string{"SELECT * FROM foo", "INSERT INTO foo(id, name) VALUES(1, 'fiona')"},
			expRW: 1,
			expRO: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rwN, roN := s.RORWCount(executeQueryRequestFromStrings(tt.stmts, proto.ConsistencyLevel_NONE, false, false, false))
			if rwN != tt.expRW {
				t.Fatalf("wrong number of RW statements, exp %d, got %d", tt.expRW, rwN)
			}
			if roN != tt.expRO {
				t.Fatalf("wrong number of RO statements, exp %d, got %d", tt.expRO, roN)
			}
		})
	}

}

func Test_StoreExecuteRaftIndex(t *testing.T) {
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

	// Execute a command and verify we get a non-zero Raft index
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, false, false)
	_, raftIndex, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	if raftIndex == 0 {
		t.Fatalf("expected non-zero Raft index, got %d", raftIndex)
	}

	t.Logf("Successfully executed command and received Raft index: %d", raftIndex)

	// Execute another command and verify the index increases
	er2 := executeRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "test")`,
	}, false, false)

	_, raftIndex2, err2 := s.Execute(context.Background(), er2)
	if err2 != nil {
		t.Fatalf("failed to execute second command: %s", err2.Error())
	}

	if raftIndex2 <= raftIndex {
		t.Fatalf("expected second Raft index (%d) to be greater than first (%d)", raftIndex2, raftIndex)
	}
}

// Test_StoreRequestRaftIndex tests that Store.Request returns the correct Raft index
func Test_StoreRequestRaftIndex(t *testing.T) {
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

	// Test 1: Write request should return a non-zero index
	writeReq := executeQueryRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)

	_, _, raftIndex, err := s.Request(context.Background(), writeReq)
	if err != nil {
		t.Fatalf("failed to execute write request: %s", err.Error())
	}
	if raftIndex == 0 {
		t.Fatalf("expected non-zero Raft index for write request, got %d", raftIndex)
	}

	// Test 2: Read-only request with NONE consistency should return index 0
	readReq := executeQueryRequestFromStrings([]string{
		`SELECT * FROM foo`,
	}, proto.ConsistencyLevel_NONE, false, false, false)

	_, _, readIndex, err := s.Request(context.Background(), readReq)
	if err != nil {
		t.Fatalf("failed to execute read request: %s", err.Error())
	}
	if readIndex != 0 {
		t.Fatalf("expected index 0 for read-only request, got %d", readIndex)
	}

	// Test 3: Another write request should return a higher index
	writeReq2 := executeQueryRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "test")`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)

	_, _, raftIndex2, err := s.Request(context.Background(), writeReq2)
	if err != nil {
		t.Fatalf("failed to execute second write request: %s", err.Error())
	}
	if raftIndex2 <= raftIndex {
		t.Fatalf("expected second Raft index (%d) to be greater than first (%d)", raftIndex2, raftIndex)
	}

	// Test 4: STRONG read should go through Raft and return a non-zero index
	strongReadReq := executeQueryRequestFromStrings([]string{
		`SELECT * FROM foo`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)

	_, _, strongReadIndex, err := s.Request(context.Background(), strongReadReq)
	if err != nil {
		t.Fatalf("failed to execute strong read request: %s", err.Error())
	}

	if strongReadIndex == 0 {
		t.Fatalf("expected non-zero Raft index for STRONG read request, got %d", strongReadIndex)
	}
	if strongReadIndex <= raftIndex2 {
		t.Fatalf("expected STRONG read Raft index (%d) to be greater than second write index (%d)", strongReadIndex, raftIndex2)
	}
}

// Test_StoreRequestRWCount tests that Store.Request returns the correct number of RW statements
func Test_StoreRequestRWCount(t *testing.T) {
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

	// Create a table first
	createReq := executeQueryRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`, proto.ConsistencyLevel_STRONG, false, false, false)
	_, nRWCreate, _, err := s.Request(context.Background(), createReq)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if nRWCreate != 1 {
		t.Fatalf("expected nRW=1 for CREATE TABLE statement, got %d", nRWCreate)
	}

	// Test 1: Single write statement should return nRW=1
	writeReq := executeQueryRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)
	_, nRW, _, err := s.Request(context.Background(), writeReq)
	if err != nil {
		t.Fatalf("failed to execute write request: %s", err.Error())
	}
	if nRW != 1 {
		t.Fatalf("expected nRW=1 for single write statement, got %d", nRW)
	}

	// Test 2: Multiple write statements should return correct nRW count
	multiWriteReq := executeQueryRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(2, "alice")`,
		`INSERT INTO foo(id, name) VALUES(3, "bob")`,
		`UPDATE foo SET name="charlie" WHERE id=1`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)
	_, nRW, _, err = s.Request(context.Background(), multiWriteReq)
	if err != nil {
		t.Fatalf("failed to execute multi-write request: %s", err.Error())
	}
	if nRW != 3 {
		t.Fatalf("expected nRW=3 for three write statements, got %d", nRW)
	}

	// Test 3: Read-only statement should return nRW=0
	readReq := executeQueryRequestFromStrings([]string{
		`SELECT * FROM foo`,
	}, proto.ConsistencyLevel_NONE, false, false, false)
	_, nRW, _, err = s.Request(context.Background(), readReq)
	if err != nil {
		t.Fatalf("failed to execute read request: %s", err.Error())
	}
	if nRW != 0 {
		t.Fatalf("expected nRW=0 for read-only statement, got %d", nRW)
	}

	// Test 4: Mixed read-write statements should return correct nRW count
	mixedReq := executeQueryRequestFromStrings([]string{
		`SELECT * FROM foo`,
		`INSERT INTO foo(id, name) VALUES(4, "diana")`,
		`SELECT * FROM foo WHERE id=4`,
		`DELETE FROM foo WHERE id=1`,
	}, proto.ConsistencyLevel_STRONG, false, false, false)
	_, nRW, _, err = s.Request(context.Background(), mixedReq)
	if err != nil {
		t.Fatalf("failed to execute mixed request: %s", err.Error())
	}
	if nRW != 2 {
		t.Fatalf("expected nRW=2 for two write statements in mixed request, got %d", nRW)
	}
}

// Test_StoreQueryRaftIndex tests that Store.Query returns the correct Raft index
func Test_StoreQueryRaftIndex(t *testing.T) {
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

	// Create table and insert data
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "test")`,
	}, false, false)
	_, writeIndex, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute write request: %s", err.Error())
	}
	if writeIndex == 0 {
		t.Fatalf("expected non-zero Raft index for write request, got %d", writeIndex)
	}

	// Test that NONE, WEAK, and LINEARIZABLE consistency levels return index 0
	levels := []struct {
		level proto.ConsistencyLevel
		name  string
	}{
		{proto.ConsistencyLevel_NONE, "NONE"},
		{proto.ConsistencyLevel_WEAK, "WEAK"},
		{proto.ConsistencyLevel_LINEARIZABLE, "LINEARIZABLE"},
	}

	for _, level := range levels {
		req := queryRequestFromString("SELECT * FROM foo", false, false, false)
		req.Level = level.level
		_, _, index, err := s.Query(context.Background(), req)
		if err != nil {
			t.Fatalf("failed to execute %s query: %s", level.name, err.Error())
		}
		if index != 0 {
			t.Fatalf("expected index 0 for %s consistency query, got %d", level.name, index)
		}
	}

	// Test STRONG consistency should return non-zero index
	strongTestReq := queryRequestFromString("SELECT * FROM foo", false, false, false)
	strongTestReq.Level = proto.ConsistencyLevel_STRONG
	_, _, strongIndex, err := s.Query(context.Background(), strongTestReq)
	if err != nil {
		t.Fatalf("failed to execute STRONG query: %s", err.Error())
	}
	if strongIndex == 0 {
		t.Fatalf("expected non-zero Raft index for STRONG consistency query, got %d", strongIndex)
	}
	if strongIndex <= writeIndex {
		t.Fatalf("expected STRONG query Raft index (%d) to be greater than write index (%d)", strongIndex, writeIndex)
	}
}

// Test_StoreQueryReturnedLevel tests that Store.Query returns the actual consistency level used
func Test_StoreQueryReturnedLevel(t *testing.T) {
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

	// Create a table
	er := executeRequestFromString("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)", false, false)
	_, _, err := s.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Test NONE level
	req := queryRequestFromString("SELECT * FROM foo", false, false, false)
	req.Level = proto.ConsistencyLevel_NONE
	_, level, _, err := s.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("failed to execute NONE query: %s", err.Error())
	}
	if level != proto.ConsistencyLevel_NONE {
		t.Fatalf("expected NONE consistency level, got %s", level)
	}

	// Test WEAK level
	req = queryRequestFromString("SELECT * FROM foo", false, false, false)
	req.Level = proto.ConsistencyLevel_WEAK
	_, level, _, err = s.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("failed to execute WEAK query: %s", err.Error())
	}
	if level != proto.ConsistencyLevel_WEAK {
		t.Fatalf("expected WEAK consistency level, got %s", level)
	}

	// Test STRONG level
	req = queryRequestFromString("SELECT * FROM foo", false, false, false)
	req.Level = proto.ConsistencyLevel_STRONG
	_, level, _, err = s.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("failed to execute STRONG query: %s", err.Error())
	}
	if level != proto.ConsistencyLevel_STRONG {
		t.Fatalf("expected STRONG consistency level, got %s", level)
	}

	// The first linearizable query retains its level even when it needs a no-op.
	req = queryRequestFromString("SELECT * FROM foo", false, false, false)
	req.Level = proto.ConsistencyLevel_LINEARIZABLE
	_, level, _, err = s.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("failed to execute LINEARIZABLE query: %s", err.Error())
	}
	if level != proto.ConsistencyLevel_LINEARIZABLE {
		t.Fatalf("expected LINEARIZABLE consistency level, got %s", level)
	}

	// Test AUTO level (should be converted to WEAK for a voter)
	req = queryRequestFromString("SELECT * FROM foo", false, false, false)
	req.Level = proto.ConsistencyLevel_AUTO
	_, level, _, err = s.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("failed to execute AUTO query: %s", err.Error())
	}
	if level != proto.ConsistencyLevel_WEAK {
		t.Fatalf("expected AUTO to be converted to WEAK for a voter, got %s", level)
	}
}

func Test_State(t *testing.T) {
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

	state := s.State()
	if state != Leader {
		t.Fatalf("single node returned incorrect state (not Leader): %v", s)
	}
}

func mustNewStoreAtPathsLn(id, dataPath string, fk bool) (*Store, net.Listener) {
	cfg := NewDBConfig()
	cfg.FKConstraints = fk

	ly := mustMockLayer("localhost:0")
	s := New(&Config{
		DBConf: cfg,
		Dir:    dataPath,
		ID:     id,
	}, ly)
	if s == nil {
		panic("failed to create new store")
	}

	// Raft's default timeouts are sized for real networks. With them a node
	// waits at least a second before it will call an election, which every
	// test that opens a Store pays for. These nodes only ever talk over
	// loopback, so much shorter timeouts are safe.
	s.HeartbeatTimeout = testRaftTimeout
	s.ElectionTimeout = testRaftTimeout
	s.LeaderLeaseTimeout = testRaftTimeout
	return s, ly
}

func mustNewStore(t *testing.T) (*Store, net.Listener) {
	return mustNewStoreAtPathsLn(random.String(), t.TempDir(), false)
}

func mustNewStoreFK(t *testing.T) (*Store, net.Listener) {
	return mustNewStoreAtPathsLn(random.String(), t.TempDir(), true)
}

type mockLayer struct {
	ln net.Listener
}

func mustMockLayer(addr string) Layer {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		panic("failed to create new listener")
	}
	return &mockLayer{ln}
}

func (m *mockLayer) Dial(addr string, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", addr, timeout)
}

func (m *mockLayer) Accept() (net.Conn, error) { return m.ln.Accept() }

func (m *mockLayer) Close() error { return m.ln.Close() }

func (m *mockLayer) Addr() net.Addr { return m.ln.Addr() }

func mustNoop(s *Store, id string) {
	af, err := s.Noop(id)
	if err != nil {
		panic("failed to write noop command")
	}
	if af.Error() != nil {
		panic("expected nil apply future error")
	}
}

// mustCreateTempFile returns the path to a new, empty temporary file. The
// file is in a directory which is removed when the test completes, and the
// test fails if that removal fails, so the file must be closed by then.
func mustCreateTempFile(t testing.TB) string {
	t.Helper()
	f := mustCreateTempFD(t)
	f.Close()
	return f.Name()
}

// mustCreateTempFD returns a new, open temporary file. The file is in a
// directory which is removed when the test completes, and the test fails if
// that removal fails, so the caller must close the file by then.
func mustCreateTempFD(t testing.TB) *os.File {
	t.Helper()
	f, err := createTemp(t.TempDir(), "rqlite-temp")
	if err != nil {
		panic("failed to create temporary file")
	}
	return f
}

func mustWriteFile(path, contents string) {
	err := os.WriteFile(path, []byte(contents), 0644)
	if err != nil {
		panic("failed to write to file")
	}
}

func mustReadFile(path string) []byte {
	b, err := os.ReadFile(path)
	if err != nil {
		panic("failed to read file")
	}
	return b
}

func mustReadRandom(b []byte) {
	_, err := rand.Read(b)
	if err != nil {
		panic("failed to read random bytes")
	}
}

func mustCopyFileToTempFile(t testing.TB, path string) string {
	t.Helper()
	f := mustCreateTempFile(t)
	mustWriteFile(f, string(mustReadFile(path)))
	return f
}

func mustParseDuration(t string) time.Duration {
	d, err := time.ParseDuration(t)
	if err != nil {
		panic("failed to parse duration")
	}
	return d
}

func mustFileSize(path string) int64 {
	n, err := fsutil.FileSize(path)
	if err != nil {
		panic("failed to get file size")
	}
	return n
}

func executeRequestFromString(s string, timings, tx bool) *proto.ExecuteRequest {
	return executeRequestFromStrings([]string{s}, timings, tx)
}

// executeRequestFromStrings converts a slice of strings into a proto.ExecuteRequest
func executeRequestFromStrings(s []string, timings, tx bool) *proto.ExecuteRequest {
	stmts := make([]*proto.Statement, len(s))
	for i := range s {
		stmts[i] = &proto.Statement{
			Sql: s[i],
		}
	}
	return &proto.ExecuteRequest{
		Request: &proto.Request{
			Statements:  stmts,
			Transaction: tx,
		},
		Timings: timings,
	}
}

func queryRequestFromString(s string, timings, tx, qualify bool) *proto.QueryRequest {
	return queryRequestFromStrings([]string{s}, timings, tx, qualify)
}

// queryRequestFromStrings converts a slice of strings into a proto.QueryRequest
func queryRequestFromStrings(s []string, timings, tx, qualify bool) *proto.QueryRequest {
	stmts := make([]*proto.Statement, len(s))
	for i := range s {
		stmts[i] = &proto.Statement{
			Sql: s[i],
		}
	}
	return &proto.QueryRequest{
		Request: &proto.Request{
			Statements:     stmts,
			Transaction:    tx,
			QualifyColumns: qualify,
		},
		Timings: timings,
	}
}

func executeQueryRequestFromString(s string, lvl proto.ConsistencyLevel, timings, tx, qualify bool) *proto.ExecuteQueryRequest {
	return executeQueryRequestFromStrings([]string{s}, lvl, timings, tx, qualify)
}

func executeQueryRequestFromStrings(s []string, lvl proto.ConsistencyLevel, timings, tx, qualify bool) *proto.ExecuteQueryRequest {
	stmts := make([]*proto.Statement, len(s))
	for i := range s {
		stmts[i] = &proto.Statement{
			Sql: s[i],
		}
	}
	return &proto.ExecuteQueryRequest{
		Request: &proto.Request{
			Statements:     stmts,
			Transaction:    tx,
			QualifyColumns: qualify,
		},
		Timings: timings,
		Level:   lvl,
	}
}

func backupRequestSQL(leader bool) *proto.BackupRequest {
	return &proto.BackupRequest{
		Format: proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL,
		Leader: leader,
	}
}

func backupRequestSQLWithTables(leader bool, tables []string) *proto.BackupRequest {
	return &proto.BackupRequest{
		Format: proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL,
		Leader: leader,
		Tables: tables,
	}
}

func backupRequestBinary(leader, vacuum, compress bool) *proto.BackupRequest {
	return &proto.BackupRequest{
		Format:   proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY,
		Leader:   leader,
		Vacuum:   vacuum,
		Compress: compress,
	}
}

func backupRequestDelete(leader, vacuum, compress bool) *proto.BackupRequest {
	return &proto.BackupRequest{
		Format:   proto.BackupRequest_BACKUP_REQUEST_FORMAT_DELETE,
		Leader:   leader,
		Vacuum:   vacuum,
		Compress: compress,
	}
}

func loadRequestFromFile(path string) *proto.LoadRequest {
	return &proto.LoadRequest{
		Data: mustReadFile(path),
	}
}

func joinRequest(id, addr string, voter bool) *proto.JoinRequest {
	return &proto.JoinRequest{
		Id:      id,
		Address: addr,
		Voter:   voter,
	}
}

func notifyRequest(id, addr string) *proto.NotifyRequest {
	return &proto.NotifyRequest{
		Id:      id,
		Address: addr,
	}
}

func removeNodeRequest(id string) *proto.RemoveNodeRequest {
	return &proto.RemoveNodeRequest{
		Id: id,
	}
}

func demoteNodeRequest(id string) *proto.DemoteNodeRequest {
	return &proto.DemoteNodeRequest{
		Id: id,
	}
}

func promoteNodeRequest(id string) *proto.PromoteNodeRequest {
	return &proto.PromoteNodeRequest{
		Id: id,
	}
}

func filesIdentical(path1, path2 string) bool {
	b1, err := os.ReadFile(path1)
	if err != nil {
		return false
	}
	b2, err := os.ReadFile(path2)
	if err != nil {
		return false
	}
	return bytes.Equal(b1, b2)
}

// waitForLeaderID waits until the Store's LeaderID is set, or the timeout
// expires. Because setting Leader ID requires Raft to set the cluster
// configuration, it's not entirely deterministic when it will be set.
func waitForLeaderID(s *Store, timeout time.Duration) (string, error) {
	tck := time.NewTicker(100 * time.Millisecond)
	defer tck.Stop()
	tmr := time.NewTimer(timeout)
	defer tmr.Stop()

	for {
		select {
		case <-tck.C:
			id, err := s.LeaderID()
			if err != nil {
				return "", err
			}
			if id != "" {
				return id, nil
			}
		case <-tmr.C:
			return "", fmt.Errorf("timeout expired")
		}
	}
}

func asJSON(v any) string {
	enc := encoding.Encoder{}
	b, err := enc.JSONMarshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to JSON marshal value: %s", err.Error()))
	}
	return string(b)
}

func asJSONAssociative(v any) string {
	enc := encoding.Encoder{
		Associative: true,
	}
	b, err := enc.JSONMarshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to JSON marshal value: %s", err.Error()))
	}
	return string(b)
}

func testPoll(t *testing.T, f func() bool, checkPeriod time.Duration, timeout time.Duration) {
	t.Helper()
	g := func(_ bool) bool {
		return f()
	}
	testPollLog(t, g, checkPeriod, timeout)
}

func testPollLog(t *testing.T, f func(to bool) bool, checkPeriod time.Duration, timeout time.Duration) {
	t.Helper()
	tck := time.NewTicker(checkPeriod)
	defer tck.Stop()
	tmr := time.NewTimer(timeout)
	defer tmr.Stop()

	for {
		select {
		case <-tck.C:
			if f(false) {
				return
			}
		case <-tmr.C:
			f(true)
			t.Fatalf("timeout expired: %s", t.Name())
		}
	}
}
