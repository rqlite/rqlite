package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

func Test_MultiNode_Leader_Followers(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Give some time for cluster config to propagate.
	time.Sleep(500 * time.Millisecond)

	// Ensure the leader is the same on both nodes.
	node0, err := s0.Leader()
	if err != nil {
		t.Fatalf("failed to get leader on single node: %s", err.Error())
	}
	node1, err := s1.Leader()
	if err != nil {
		t.Fatalf("failed to get leader on follower: %s", err.Error())
	}
	if !node0.Equal(node1) {
		t.Fatalf("leader mismatch, got: %s, exp: %s", node1.ID, node0.ID)
	}
	if node0.Suffrage != proto.Suffrage_VOTER {
		t.Fatalf("incorrect suffrage for leader")
	}

	// Check the followers returned by each node, and compare.
	followers0, err := s0.Followers()
	if err != nil {
		t.Fatalf("failed to get followers on single node: %s", err.Error())
	}
	followers1, err := s1.Followers()
	if err != nil {
		t.Fatalf("failed to get followers on follower: %s", err.Error())
	}
	if len(followers0) != 1 || len(followers1) != 1 {
		t.Fatalf("expected one follower on each node, got: %d, %d", len(followers0), len(followers1))
	}
	if !followers0[0].Equal(followers1[0]) {
		t.Fatalf("followers mismatch, got: %s, exp: %s", followers1[0].ID, followers0[0].ID)
	}

	if followers0[0].Suffrage != proto.Suffrage_VOTER {
		t.Fatalf("incorrect suffrage for Follower")
	}

	for _, n := range []*Store{s0, s1} {
		if n.IsStandalone() {
			t.Fatalf("expected multi-node store to not be standalone")
		}
	}
}

func Test_MultiNode_Leader_VerifyLeader(t *testing.T) {
	// Keep s0 leader through brief CI stalls until the test closes s1.
	newStore := func() (*Store, net.Listener) {
		const timeout = 200 * time.Millisecond
		s, ln := mustNewStore(t)
		s.HeartbeatTimeout = timeout
		s.ElectionTimeout = timeout
		s.LeaderLeaseTimeout = timeout
		return s, ln
	}

	s0, ln0 := newStore()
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
	if err := s0.VerifyLeader(); err != nil {
		t.Fatalf("failed to verify leader on single node: %s", err.Error())
	}

	s1, ln1 := newStore()
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Ensure the leader is the same on both nodes.
	node0, err := s0.Leader()
	if err != nil {
		t.Fatalf("failed to get leader on single node: %s", err.Error())
	}
	node1, err := s1.Leader()
	if err != nil {
		t.Fatalf("failed to get leader on follower: %s", err.Error())
	}
	if !node0.Equal(node1) {
		t.Fatalf("leader mismatch, got: %s, exp: %s", node1.ID, node0.ID)
	}

	// Verify the leader on both nodes.
	if err := s0.VerifyLeader(); err != nil {
		t.Fatalf("failed to verify leader on leader: %s", err.Error())
	}
	if err := s1.VerifyLeader(); err == nil {
		t.Fatalf("expected error verifying leader on follower")
	}
	if err := s1.Close(true); err != nil {
		t.Fatalf("failed to close follower: %s", err.Error())
	}

	// Be sure the follower is shut down. It seems that still-open network
	// connections to the follower can cause VerifyLeader to return nil.
	time.Sleep(time.Second)
	if err := s0.VerifyLeader(); err == nil {
		t.Fatalf("expected error verifying leader due to lack of quorum")
	}
}

// Test_MultiNode_LeaderObservations tests that the leader change
// notifications work as expected in a multi-node cluster.
func Test_MultiNode_LeaderObservations(t *testing.T) {
	var wg sync.WaitGroup

	ch0 := make(chan bool)
	wg.Go(func() {
		b := <-ch0
		if !b {
			t.Errorf("expected true on ch0, got false")
		}
	})

	ch1 := make(chan bool)
	wg.Go(func() {
		b := <-ch1
		if b {
			t.Errorf("expected false on ch1, got false")
		}
	})

	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	s0.RegisterLeaderChange(ch0)
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s0.Close(true)

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	s1.RegisterLeaderChange(ch1)
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	wg.Wait()
}

// Test_MultiNodeSimple tests that the core operation of a multi-node
// cluster works as expected. That is, with a two node cluster, writes
// actually replicate, and reads are consistent.
func Test_MultiNodeSimple(t *testing.T) {
	s0, ln := mustNewStore(t)
	defer ln.Close()
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()

	// This test expects one leader and fixed commit indexes. Use Raft's
	// default timeouts so a brief CI stall doesn't trigger an election.
	for _, s := range []*Store{s0, s1} {
		s.HeartbeatTimeout = 0
		s.ElectionTimeout = 0
		s.LeaderLeaseTimeout = 0
	}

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

	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Write some data.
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

	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 250*time.Millisecond, 3*time.Second)

	ci, err := s0.CommitIndex()
	if err != nil {
		t.Fatalf("failed to retrieve commit index: %s", err.Error())
	}
	if exp, got := uint64(4), ci; exp != got {
		t.Fatalf("wrong commit index, got: %d, exp: %d", got, exp)
	}
	lci, err := s0.LeaderCommitIndex()
	if err != nil {
		t.Fatalf("failed to retrieve commit index: %s", err.Error())
	}
	if exp, got := uint64(4), lci; exp != got {
		t.Fatalf("wrong leader commit index, got: %d, exp: %d", got, exp)
	}

	if err := s0.WaitForCommitIndex(4, time.Second); err != nil {
		t.Fatalf("failed to wait for commit index: %s", err.Error())
	}
	if err := s0.WaitForCommitIndex(5, 500*time.Millisecond); err == nil {
		t.Fatalf("unexpectedly waited successfully for commit index")
	}

	// Both nodes should report the replicated index, each with its own Raft role.
	for node, role := range map[*Store]string{s0: "Leader", s1: "Follower"} {
		values, err := node.RaftMetrics().Read()
		if err != nil {
			t.Fatal(err)
		}
		if values["role"] != role || values["term"] != node.raft.CurrentTerm() ||
			values["commit_index"] != ci || values["applied_index"] != idx {
			t.Fatalf("unexpected Raft metrics for %s: %v", role, values)
		}
	}

	// Now, do a NONE consistency query on each node, to actually confirm the data
	// has been replicated.
	testFn1 := func(t *testing.T, s *Store) {
		t.Helper()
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
	testFn1(t, s0)
	testFn1(t, s1)

	ci, err = s1.CommitIndex()
	if err != nil {
		t.Fatalf("failed to retrieve commit index: %s", err.Error())
	}
	if exp, got := uint64(4), ci; exp != got {
		t.Fatalf("wrong commit index, got: %d, exp: %d", got, exp)
	}
	lci, err = s1.LeaderCommitIndex()
	if err != nil {
		t.Fatalf("failed to retrieve commit index: %s", err.Error())
	}
	if exp, got := uint64(4), lci; exp != got {
		t.Fatalf("wrong leader commit index, got: %d, exp: %d", got, exp)
	}

	if err := s1.WaitForCommitIndex(4, time.Second); err != nil {
		t.Fatalf("failed to wait for commit index: %s", err.Error())
	}
	if err := s1.WaitForCommitIndex(5, 500*time.Millisecond); err == nil {
		t.Fatalf("unexpectedly waited successfully for commit index")
	}

	// Write another row using Request
	rr := executeQueryRequestFromString("INSERT INTO foo(id, name) VALUES(2, 'fiona')", proto.ConsistencyLevel_STRONG, false, false, false)
	_, _, _, err = s0.Request(context.Background(), rr)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 250*time.Millisecond, 3*time.Second)

	// Now, do a NONE consistency query on each node, to actually confirm the data
	// has been replicated.
	testFn2 := func(t *testing.T, s *Store) {
		t.Helper()
		qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2]]}]`, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
	testFn2(t, s0)
	testFn2(t, s1)
}

// Test_MultiNode_AutoVacuum checks that only the leader schedules automatic
// VACUUMs. The node with scheduling enabled must wait until it becomes leader
// to propose a VACUUM. The row IDs show when the VACUUM ran. A separate test,
// Test_MultiNode_VacuumReplay, checks implicit row IDs after a follower joins.
func Test_MultiNode_AutoVacuum(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	s0.ElectionTimeout = 10 * time.Second // Allow time for leadership transfer.
	if err := s0.Open(); err != nil {
		t.Fatal(err)
	}
	defer s0.Close(true)
	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	s1.AutoVacInterval = 50 * time.Millisecond
	if err := s1.Open(); err != nil {
		t.Fatal(err)
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo(name TEXT)`,
		`INSERT INTO foo(rowid, name) VALUES (42, 'fiona')`,
	}, false, true)
	_, idx, err := s0.Execute(t.Context(), er)
	if err != nil {
		t.Fatal(err)
	}
	testPoll(t, func() bool { return s1.DBAppliedIndex() == idx }, 10*time.Millisecond, 5*time.Second)

	checkRowID := func(s *Store, id int) {
		t.Helper()
		rows, err := s.db.QueryStringStmt(`SELECT rowid, name FROM foo`)
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf(`[{"columns":["rowid","name"],"types":["integer","text"],"values":[[%d,"fiona"]]}]`, id)
		if got := asJSON(rows); got != want {
			t.Fatalf("node %s: expected %s, got %s", s.ID(), want, got)
		}
	}

	// Let the follower's timer fire before checking that the row ID is unchanged.
	time.Sleep(2 * s1.AutoVacInterval)
	checkRowID(s1, 42)
	if err := s1.Vacuum(); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected follower to reject VACUUM, got %v", err)
	}

	// Only s1 has auto-vacuum enabled. Transfer leadership to s1 so its
	// timer can trigger a VACUUM that s0 must also apply through Raft.
	if err := s0.Stepdown(true, s1.ID()); err != nil {
		t.Fatal(err)
	}
	testPoll(t, func() bool {
		return s1.IsLeader() && s1.DBAppliedIndex() > idx && s0.DBAppliedIndex() > idx
	}, 10*time.Millisecond, 5*time.Second)
	checkRowID(s0, 1)
	checkRowID(s1, 1)
}

// Test_MultiNode_VacuumReplay checks that a joining follower gets the same
// implicit row IDs as the leader after installing a snapshot and replaying
// the subsequent Raft log entries, including VACUUM.
func Test_MultiNode_VacuumReplay(t *testing.T) {
	leader := newMaintenanceTestLeader(t)

	// Let SQLite assign the row IDs. Keep the table unindexed and omit an
	// INTEGER PRIMARY KEY so VACUUM can renumber the surviving rows.
	executeTransaction(t, leader, `CREATE TABLE records(name TEXT)`)
	snapshotIdx := executeTransaction(t, leader,
		`INSERT INTO records VALUES ('alice'), ('bob'), ('carol'), ('dave'), ('eve')`,
	)

	// Keep only one trailing log entry. This removes CREATE TABLE from
	// the log, forcing a new follower to get the snapshot from the leader.
	if err := leader.Snapshot(1); err != nil {
		t.Fatal(err)
	}

	// Leave gaps in the row IDs, then close them with VACUUM. Both writes
	// must follow the snapshot so the follower has to replay them.
	deleteIdx := executeTransaction(t, leader, `DELETE FROM records WHERE name IN ('bob', 'dave')`)
	const query = `SELECT rowid, name FROM records ORDER BY rowid`
	if got, want := localRows(t, leader, query, 3), `[[1,"alice"],[3,"carol"],[5,"eve"]]`; got != want {
		t.Fatalf("before VACUUM: got %s, want %s", got, want)
	}
	if err := leader.Vacuum(); err != nil {
		t.Fatal(err)
	}
	vacuumIdx := leader.DBAppliedIndex()
	if vacuumIdx <= deleteIdx {
		t.Fatal("VACUUM did not advance the applied database index")
	}
	leaderRows := localRows(t, leader, query, 3)
	if want := `[[1,"alice"],[2,"carol"],[3,"eve"]]`; leaderRows != want {
		t.Fatalf("after VACUUM: got %s, want %s", leaderRows, want)
	}

	// Join only after VACUUM has committed. Verify that the follower
	// installed the pre-DELETE snapshot and applied through VACUUM.
	follower := joinMaintenanceTestFollower(t, leader)
	testPoll(t, func() bool { return follower.DBAppliedIndex() == vacuumIdx }, 10*time.Millisecond, 5*time.Second)
	snaps, err := follower.snapshotStore.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) == 0 || snaps[0].Index != snapshotIdx {
		t.Fatalf("expected follower to install snapshot at index %d, got %v", snapshotIdx, snaps)
	}

	// Compare the row ID assigned to each name in the two local databases.
	if followerRows := localRows(t, follower, query, 3); followerRows != leaderRows {
		t.Fatalf("row IDs differ after replay: leader has %s, follower has %s", leaderRows, followerRows)
	}
}

// Test_MultiNode_AutoOptimize enables auto-optimization only on the follower.
// It must leave statistics alone until it becomes leader, then replicate the
// analysis to the other node even though that node has the feature disabled.
func Test_MultiNode_AutoOptimize(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	s0.ElectionTimeout = 10 * time.Second // Allow time for leadership transfer.
	if err := s0.Open(); err != nil {
		t.Fatal(err)
	}
	defer s0.Close(true)
	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	s1.AutoOptimizeInterval = 50 * time.Millisecond
	if err := s1.Open(); err != nil {
		t.Fatal(err)
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	// Start with a different limit and enough identical keys to distinguish
	// the replicated limit from both the previous setting and a full scan.
	const numRows = 2 * DefaultAnalyzeLimit
	er := executeRequestFromStrings([]string{
		`PRAGMA analysis_limit=1`,
		`CREATE TABLE foo(x TEXT)`,
		`CREATE INDEX foo_x ON foo(x)`,
		fmt.Sprintf(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<%d)
		 INSERT INTO foo SELECT 'a' FROM n`, numRows),
		`CREATE TABLE "some.""quoted"" table"(x INTEGER UNIQUE)`,
		`INSERT INTO "some.""quoted"" table" VALUES (1), (2)`,
	}, false, true)
	results, idx, err := s0.Execute(t.Context(), er)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range results {
		if r.GetE() == nil || r.GetE().GetError() != "" {
			t.Fatal(asJSON(r))
		}
	}
	testPoll(t, func() bool { return s1.DBAppliedIndex() == idx }, 10*time.Millisecond, 5*time.Second)

	// Allow the follower's ticker to fire before checking that analysis is still pending.
	time.Sleep(2 * s1.AutoOptimizeInterval)
	if stmts, err := s1.db.AnalyzeStatements(DefaultAnalyzeLimit); err != nil || len(stmts) != 3 {
		t.Fatalf("expected a limit and two ANALYZE statements, got %q, err %v", stmts, err)
	}

	if err := s0.Stepdown(true, s1.ID()); err != nil {
		t.Fatal(err)
	}
	testPoll(t, func() bool {
		return s1.IsLeader() && s1.DBAppliedIndex() > idx && s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 10*time.Millisecond, 5*time.Second)

	// With identical keys, SQLite counts the first entry past the limit and finds no next key.
	want := fmt.Sprintf(`[{"columns":["tbl","stat"],"types":["text","text"],"values":[["foo","%d %d"],["some.\"quoted\" table","2 1"]]}]`, numRows, DefaultAnalyzeLimit+1)
	for _, s := range []*Store{s0, s1} {
		rows, err := s.db.QueryStringStmt(`SELECT tbl, stat FROM sqlite_stat1 ORDER BY tbl`)
		if err != nil {
			t.Fatal(err)
		}
		if got := asJSON(rows); got != want {
			t.Fatalf("node %s: expected %s, got %s", s.ID(), want, got)
		}
	}

	// With no candidates another check must not append a Raft entry.
	idx = s1.DBAppliedIndex()
	if _, err := s1.Optimize(DefaultAnalyzeLimit); err != nil {
		t.Fatal(err)
	}
	if got := s1.DBAppliedIndex(); got != idx {
		t.Fatalf("unexpected database write at index %d after analysis at %d", got, idx)
	}
}

// Test_MultiNode_AutoOptimize_NoDivergence checks that auto-optimization leaves
// both nodes with identical data after INSERT ... SELECT without ORDER BY.
// The index visits matching rows in descending ID order, while a table scan
// visits them in ascending order. Analyzing only the leader can therefore
// change both the row chosen by LIMIT 1 and the IDs assigned to a full copy.
func Test_MultiNode_AutoOptimize_NoDivergence(t *testing.T) {
	leader := newMaintenanceTestLeader(t)
	follower := joinMaintenanceTestFollower(t, leader)

	// Keep all rows in one bucket. Sample more than half the index so SQLite
	// switches from the descending index to a table scan after ANALYZE.
	const numRows = DefaultAnalyzeLimit + DefaultAnalyzeLimit/2
	executeAndWait(t, leader, follower,
		`CREATE TABLE src(id INTEGER PRIMARY KEY, bucket INTEGER, payload TEXT)`,
		`CREATE INDEX by_bucket ON src(bucket, id DESC)`,
		fmt.Sprintf(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<%d)
		 INSERT INTO src SELECT i, 1, 'row-' || i FROM n`, numRows),
		`CREATE TABLE dst(id INTEGER PRIMARY KEY, payload TEXT)`,
	)

	// Trigger auto-optimization on the leader once both nodes have the same source data.
	if _, err := leader.Optimize(DefaultAnalyzeLimit); err != nil {
		t.Fatal(err)
	}

	// Confirm SQLite analyzed the index so skipping analysis can't make the test pass.
	localRows(t, leader, `SELECT stat FROM sqlite_stat1 WHERE idx='by_bucket'`, 1)

	// Compare the stored rows without assuming which scan order SQLite chose.
	checkCopy := func(stmt string, want int) {
		t.Helper()

		// Clear dst so each copy starts with an empty table and IDs start at 1.
		executeAndWait(t, leader, follower, `DELETE FROM dst`, stmt)

		// Read back in ID order to compare the payload assigned to each generated ID.
		const query = `SELECT id, payload FROM dst ORDER BY id`
		if l, f := localRows(t, leader, query, want), localRows(t, follower, query, want); l != f {
			t.Errorf("%s: rows differ: leader has %s, follower has %s", stmt, l, f)
		}
	}

	// LIMIT 1 should pick the same source row on both nodes.
	checkCopy(`INSERT INTO dst(payload) SELECT payload FROM src WHERE bucket=1 LIMIT 1`, 1)

	// A full copy should assign the same ID to each payload on both nodes.
	checkCopy(`INSERT INTO dst(payload) SELECT payload FROM src WHERE bucket=1`, numRows)
}

// Test_MultiNode_TimePinned tests that INSERTs which result in SQLite inserting a timestamp
// result in the same timestamp on each node. This is to check that the timestamp stored in
// the Raft log entry pins the SQLite time on each node during the write.
func Test_MultiNode_TimePinned(t *testing.T) {
	s0, ln := mustNewStore(t)
	defer ln.Close()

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

	// Write some data, with the request built as it would be had it been
	// received by the HTTP layer: each statement carries the time it was
	// received, and the request asks for that time to be pinned. The current
	// time is read by a column default and, in the last statement, by a
	// time function which is passed 'now' as a parameter.
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT, TIMESTAMP DATETIME DEFAULT(datetime('subsec')))`,
		`INSERT INTO foo (id, name) VALUES (1, 'fiona')`,
		`CREATE TABLE bar (id INTEGER PRIMARY KEY, ts TEXT)`,
		`INSERT INTO bar (id, ts) VALUES (1, datetime(?, 'subsec'))`,
	}, false, false)
	er.Request.Statements[3].Parameters = []*proto.Parameter{{Value: &proto.Parameter_S{S: "now"}}}
	er.Request.PinTime = true
	for _, stmt := range er.Request.Statements {
		stmt.Timestamp = &proto.Timestamp{UnixNano: time.Now().UnixNano()}
	}
	results, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	for i, result := range results {
		if result.GetE() == nil || result.GetE().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(result))
		}
	}

	// Fire up another node, have it join, and apply the SQL statements.
	time.Sleep(100 * time.Millisecond) // Ensure a little time passes.
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()

	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Since the timestamps are pinned via the Raft log entry, the row on each node should be identical.
	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 100*time.Millisecond, 3*time.Second)
	queryFn := func(t *testing.T, s *Store) string {
		t.Helper()
		qr := queryRequestFromStrings([]string{"SELECT * FROM foo", "SELECT * FROM bar"}, false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		return asJSON(r)
	}

	r0 := queryFn(t, s0)
	r1 := queryFn(t, s1)
	if r0 != r1 {
		t.Fatalf(`"rows don't match: "%s" and "%s"`, r0, r1)
	}
}

// Test_MultiNode_TimePinnedAtCommit checks that Execute and Request use the
// final statement's timestamp for writes that SQLite performs during commit.
// The statement-level pin ends when the final statement returns. But, for
// example, FTS5 flushes its index later, during commit, firing a trigger
// that inserts an audit row. Without a pin around commit, the row's
// CURRENT_TIMESTAMP default reads each the local node's wall clock, so nodes
// could diverge in terms of data.
func Test_MultiNode_TimePinnedAtCommit(t *testing.T) {
	openStore := func(t *testing.T) *Store {
		t.Helper()
		s, ln := mustNewStore(t)
		t.Cleanup(func() { ln.Close() })
		if err := s.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close(true) })
		return s
	}

	for _, api := range []string{"Execute", "Request"} {
		t.Run(api, func(t *testing.T) {
			leader := openStore(t)
			if err := leader.Bootstrap(NewServer(leader.ID(), leader.Addr(), true)); err != nil {
				t.Fatal(err)
			}
			if _, err := leader.WaitForLeader(10 * time.Second); err != nil {
				t.Fatal(err)
			}

			// FTS5 flushes its index during commit. An insert into its shadow table
			// then fires this trigger, which reads SQLite's clock via the audit default.
			for _, r := range mustExecute(t, leader, []string{
				`CREATE TABLE audit (source TEXT, ts TEXT DEFAULT CURRENT_TIMESTAMP)`,
				`CREATE VIRTUAL TABLE ft USING fts5(body)`,
				`CREATE TRIGGER on_flush AFTER INSERT ON ft_idx BEGIN
					INSERT INTO audit(source) VALUES ('commit');
				END`,
			}) {
				if r.GetE() == nil || r.GetE().GetError() != "" {
					t.Fatalf("create audit schema: %s", asJSON(r))
				}
			}

			er := executeRequestFromStrings([]string{
				`INSERT INTO ft(body) VALUES ('apple')`,
				`INSERT INTO audit(source) VALUES ('statement')`,
				"", // A skipped statement must not change the commit time.
			}, false, true)
			er.Request.PinTime = true
			er.Request.Statements[0].Timestamp = &proto.Timestamp{UnixNano: time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()}
			er.Request.Statements[1].Timestamp = &proto.Timestamp{UnixNano: time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()}

			var results []*proto.ExecuteQueryResponse
			var idx uint64
			var err error
			if api == "Execute" {
				results, idx, err = leader.Execute(t.Context(), er)
			} else {
				results, _, idx, err = leader.Request(t.Context(), &proto.ExecuteQueryRequest{Request: er.Request})
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range results {
				if r.GetE() == nil || r.GetE().GetError() != "" {
					t.Fatalf("execute transaction: %s", asJSON(r))
				}
			}

			// Let CURRENT_TIMESTAMP advance by a full second before replay.
			time.Sleep(time.Second)
			follower := openStore(t)
			if err := leader.Join(joinRequest(follower.ID(), follower.Addr(), true)); err != nil {
				t.Fatal(err)
			}
			testPoll(t, func() bool { return follower.DBAppliedIndex() >= idx }, 50*time.Millisecond, 5*time.Second)
			if leader.numSnapshots.Load() != 0 {
				t.Fatal("expected follower to replay the transaction from the Raft log")
			}

			qr := queryRequestFromString("SELECT source, ts FROM audit ORDER BY source", false, false, false)
			qr.Level = proto.ConsistencyLevel_NONE
			const want = `[["commit","2002-01-01 00:00:00"],["statement","2002-01-01 00:00:00"]]`
			for role, node := range map[string]*Store{"leader": leader, "follower": follower} {
				rows, _, _, err := node.Query(t.Context(), qr)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].Error != "" {
					t.Fatalf("query audit on %s: %s", role, asJSON(rows))
				}
				if got := asJSON(rows[0].Values); got != want {
					t.Errorf("audit on %s: got %s, want %s", role, got, want)
				}
			}
		})
	}
}

// Test_MultiNode_RandomSeeded tests that INSERTs which result in SQLite generating random
// values result in the same values on each node. This is to check that the seed stored in
// the Raft log entry is used by each node during the write.
func Test_MultiNode_RandomSeeded(t *testing.T) {
	s0, ln := mustNewStore(t)
	defer ln.Close()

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

	// Write some data, with the request built as it would be had it been
	// received by the HTTP layer: it carries a seed, and asks for the seed to
	// be used. Random values are generated by column defaults, by a trigger
	// and, in the last statement, by a function which is passed a parameter.
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT, r INTEGER DEFAULT (random()), b BLOB DEFAULT (randomblob(16)))`,
		`CREATE TABLE log (id INTEGER, r INTEGER)`,
		`CREATE TRIGGER trg AFTER INSERT ON foo BEGIN INSERT INTO log VALUES (NEW.id, random()); END`,
		`INSERT INTO foo (id, name) VALUES (1, 'fiona')`,
		`CREATE TABLE bar (id INTEGER PRIMARY KEY, b BLOB)`,
		`INSERT INTO bar (id, b) VALUES (1, randomblob(?))`,
	}, false, false)
	er.Request.Statements[5].Parameters = []*proto.Parameter{{Value: &proto.Parameter_I{I: 16}}}
	er.Request.PinRandom = true
	er.Request.RandomSeed = []byte("0123456789abcdef0123456789abcdef")
	results, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	for i, result := range results {
		if result.GetE() == nil || result.GetE().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(result))
		}
	}

	// Fire up another node, have it join, and apply the SQL statements.
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()

	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Since each node uses the seed in the Raft log entry, the rows on each node should be identical.
	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 100*time.Millisecond, 3*time.Second)
	queryFn := func(t *testing.T, s *Store) string {
		t.Helper()
		qr := queryRequestFromStrings([]string{"SELECT * FROM foo", "SELECT * FROM log", "SELECT * FROM bar"}, false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		return asJSON(r)
	}

	r0 := queryFn(t, s0)
	r1 := queryFn(t, s1)
	if r0 != r1 {
		t.Fatalf(`"rows don't match: "%s" and "%s"`, r0, r1)
	}
}

// Test_MultiNode_RandomRowID checks that replaying an INSERT after the maximum
// ROWID is in use generates the same ROWID on both nodes. This happens due
// the underlying driver. Its seeding controls ROW ID generation.
func Test_MultiNode_RandomRowID(t *testing.T) {
	leader, ln := mustNewStore(t)
	defer ln.Close()
	if err := leader.Open(); err != nil {
		t.Fatal(err)
	}
	defer leader.Close(true)
	if err := leader.Bootstrap(NewServer(leader.ID(), leader.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	// Without AUTOINCREMENT, SQLite picks a random unused ROWID for the
	// second insert because it cannot increment the largest ROWID.
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo (id, name) VALUES (9223372036854775807, 'max')`,
		`INSERT INTO foo (name) VALUES ('auto')`,
	}, false, false)
	er.Request.PinRandom = true
	er.Request.RandomSeed = []byte("0123456789abcdef0123456789abcdef")
	results, idx, err := leader.Execute(t.Context(), er)
	if err != nil {
		t.Fatal(err)
	}
	for i, result := range results {
		if result.GetE() == nil || result.GetE().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(result))
		}
	}

	follower, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := follower.Open(); err != nil {
		t.Fatal(err)
	}
	defer follower.Close(true)
	if err := leader.Join(joinRequest(follower.ID(), follower.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	testPoll(t, func() bool { return follower.DBAppliedIndex() >= idx }, 50*time.Millisecond, 5*time.Second)
	if leader.numSnapshots.Load() != 0 {
		t.Fatal("expected follower to replay the inserts from the Raft log")
	}

	localRows := func(s *Store) string {
		t.Helper()
		qr := queryRequestFromString(`SELECT id, name FROM foo WHERE name="auto"`, false, false, false)
		qr.Level = proto.ConsistencyLevel_NONE
		rows, _, _, err := s.Query(t.Context(), qr)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 1 {
			t.Fatalf("expected 1 row on node %s, got %s", s.ID(), asJSON(rows))
		}
		return asJSON(rows[0].Values)
	}
	if l, f := localRows(leader), localRows(follower); l != f {
		t.Fatalf("rows differ: leader has %s, follower has %s", l, f)
	}
}

// Test_MultiNode_RandomSeededAtCommit checks that Execute and Request keep
// the seed in place for writes that SQLite performs during commit. For
// example, FTS5 flushes its index during commit, firing a trigger that
// inserts an audit row. Without the seed in place during commit, the row's
// random() default would be evaluated by each node on its own, so nodes could
// diverge in terms of data.
func Test_MultiNode_RandomSeededAtCommit(t *testing.T) {
	openStore := func(t *testing.T) *Store {
		t.Helper()
		s, ln := mustNewStore(t)
		t.Cleanup(func() { ln.Close() })
		if err := s.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close(true) })
		return s
	}

	for _, api := range []string{"Execute", "Request"} {
		t.Run(api, func(t *testing.T) {
			leader := openStore(t)
			if err := leader.Bootstrap(NewServer(leader.ID(), leader.Addr(), true)); err != nil {
				t.Fatal(err)
			}
			if _, err := leader.WaitForLeader(10 * time.Second); err != nil {
				t.Fatal(err)
			}

			// FTS5 flushes its index during commit. An insert into its shadow table
			// then fires this trigger, which generates a random value via the audit default.
			for _, r := range mustExecute(t, leader, []string{
				`CREATE TABLE audit (source TEXT, r INTEGER DEFAULT (random()))`,
				`CREATE VIRTUAL TABLE ft USING fts5(body)`,
				`CREATE TRIGGER on_flush AFTER INSERT ON ft_idx BEGIN
					INSERT INTO audit(source) VALUES ('commit');
				END`,
			}) {
				if r.GetE() == nil || r.GetE().GetError() != "" {
					t.Fatalf("create audit schema: %s", asJSON(r))
				}
			}

			er := executeRequestFromStrings([]string{
				`INSERT INTO ft(body) VALUES ('apple')`,
				`INSERT INTO audit(source) VALUES ('statement')`,
			}, false, true)
			er.Request.PinRandom = true
			er.Request.RandomSeed = []byte("0123456789abcdef0123456789abcdef")

			var results []*proto.ExecuteQueryResponse
			var idx uint64
			var err error
			if api == "Execute" {
				results, idx, err = leader.Execute(t.Context(), er)
			} else {
				results, _, idx, err = leader.Request(t.Context(), &proto.ExecuteQueryRequest{Request: er.Request})
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range results {
				if r.GetE() == nil || r.GetE().GetError() != "" {
					t.Fatalf("execute transaction: %s", asJSON(r))
				}
			}

			follower := openStore(t)
			if err := leader.Join(joinRequest(follower.ID(), follower.Addr(), true)); err != nil {
				t.Fatal(err)
			}
			testPoll(t, func() bool { return follower.DBAppliedIndex() >= idx }, 50*time.Millisecond, 5*time.Second)
			if leader.numSnapshots.Load() != 0 {
				t.Fatal("expected follower to replay the transaction from the Raft log")
			}

			auditFn := func(t *testing.T, s *Store, query string) string {
				t.Helper()
				qr := queryRequestFromString(query, false, false, false)
				qr.Level = proto.ConsistencyLevel_NONE
				rows, _, _, err := s.Query(t.Context(), qr)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].Error != "" {
					t.Fatalf("query audit: %s", asJSON(rows))
				}
				return asJSON(rows[0].Values)
			}

			const query = "SELECT source, r FROM audit ORDER BY source"
			if l, f := auditFn(t, leader, query), auditFn(t, follower, query); l != f {
				t.Fatalf("audit rows don't match: leader has %s, follower has %s", l, f)
			}

			// Both rows are present, and the row written during commit did not
			// get the value the statement before it got.
			if got, want := auditFn(t, leader, "SELECT COUNT(*), COUNT(DISTINCT r) FROM audit"), `[[2,2]]`; got != want {
				t.Fatalf("audit on leader: got %s, want %s", got, want)
			}
		})
	}
}

// Test_MultiNodeNode_CommitIndexes tests that the commit indexes are
// correctly updated as nodes join and leave the cluster, and as
// commands are committed through the Raft log.
func Test_MultiNodeNode_CommitIndexes(t *testing.T) {
	// This test assumes a stable leader and fixed log indexes. Use Raft's
	// default timeouts so a brief CI stall doesn't trigger an election.
	newStore := func() (*Store, net.Listener) {
		s, ln := mustNewStore(t)
		s.HeartbeatTimeout = 0
		s.ElectionTimeout = 0
		s.LeaderLeaseTimeout = 0
		return s, ln
	}

	s0, ln0 := newStore()
	defer s0.Close(true)
	defer ln0.Close()
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	_, err := s0.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	s1, ln1 := newStore()
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, func() bool {
		// The config change command coming through the log due to s1 joining is not instant.
		return s1.raft.CommitIndex() == 3
	}, 50*time.Millisecond, 2*time.Second)
	if exp, got := uint64(0), s1.raftTn.CommandCommitIndex(); exp != got {
		t.Fatalf("wrong command commit index, got: %d, exp %d", got, exp)
	}

	// Send an FSM command through the log, ensure the indexes are correctly updated
	// on the follower.
	s0.Noop("don't care")
	testPoll(t, func() bool {
		return s1.numNoops.Load() == 1
	}, 50*time.Millisecond, 2*time.Second)
	if exp, got := uint64(4), s1.raft.CommitIndex(); exp != got {
		t.Fatalf("wrong commit index, got: %d, exp %d", got, exp)
	}
	if exp, got := uint64(4), s1.raftTn.CommandCommitIndex(); exp != got {
		t.Fatalf("wrong command commit index, got: %d, exp %d", got, exp)
	}

	// Join another node to the cluster, which will result in Raft cluster
	// config commands through the log, but no FSM commands.
	s2, ln2 := newStore()
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s2.Close(true)
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s2.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, func() bool {
		// The config change command coming through the log due to s2 joining is not instant.
		return s2.raft.CommitIndex() == 5
	}, 50*time.Millisecond, 2*time.Second)
	if exp, got := uint64(4), s2.raftTn.CommandCommitIndex(); exp != got {
		t.Fatalf("wrong command commit index, got: %d, exp %d", got, exp)
	}

	// First node to join should also reflect the new cluster config
	// command.
	testPoll(t, func() bool {
		// The config change command coming through the log due to s2 joining is not instant.
		return s1.raft.CommitIndex() == 5
	}, 50*time.Millisecond, 2*time.Second)
	if exp, got := uint64(4), s1.raftTn.CommandCommitIndex(); exp != got {
		t.Fatalf("wrong command commit index, got: %d, exp %d", got, exp)
	}
}

// Test_MultiNodeSnapshot_Joins performs some stress testing of snapshots and then joining
// when there are multiple unreaped Snapshots which will be sent to the joining node.
func Test_MultiNodeSnapshot_Joins(t *testing.T) {
	// Fire up first node and create a table.
	s0, ln := mustNewStore(t)
	s0.NoSnapshotOnClose = true

	// Effectively disable automatic snapshotting.
	s0.SnapshotReapThreshold = 24
	s0.SnapshotThreshold = 10000
	s0.SnapshotThresholdWALSize = 1000000000

	defer ln.Close()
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
	er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Convenience function to insert a record.
	insertRecord := func(s *Store, n int) {
		t.Helper()
		stmts := make([]string, 0, n)
		for range n {
			stmts = append(stmts, `INSERT INTO foo(name) VALUES("fiona")`)
		}
		er = executeRequestFromStrings(stmts, false, false)
		_, _, err = s.Execute(context.Background(), er)
		if err != nil {
			t.Fatalf("failed to execute on single node: %s", err.Error())
		}
	}

	// Snapshot and insert.
	for range 20 {
		if err := s0.Snapshot(0); err != nil {
			t.Fatalf("failed to snapshot single-node store: %s", err.Error())
		}
		insertRecord(s0, 100)
	}

	qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_STRONG
	r, _, _, err := s0.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2000]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Fire up second node.
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Check that the joining node eventually gets the records.
	testPoll(t, func() bool {
		qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s1.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[2000]]}]`, asJSON(r); exp != got {
			return false
		}
		return true
	}, 100*time.Millisecond, 5*time.Second)
}

// Test_MultiNodeSnapshot_ErrorMessage tests that a snapshot fails with a specific
// error message when the snapshot is attempted too soon after joining a cluster.
// Hashicorp Raft doesn't expose a typed error, so we have to check the error
// message in the production code. This test makes sure the text doesn't change.
func Test_MultiNodeSnapshot_ErrorMessage(t *testing.T) {
	s0, ln := mustNewStore(t)
	defer ln.Close()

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
	s0.Noop("don't care") // If it fails, we'll find out later.

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()

	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join single-node store: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	err := s0.Snapshot(0)
	if err == nil {
		t.Fatalf("expected error when snapshotting multi-node store immediately after joining")
	}
	if !strings.Contains(err.Error(), "wait until the configuration entry at") {
		t.Fatalf("expected error to contain 'wait until the configuration entry at', got %s", err.Error())
	}
}

// Test_MultiNodeSnapshot_BlockedSnapshot ensures that if a Snapshot is failed by the Raft
// subsystem after a WAL has been checkpointed into the main DB, then the Store will have a
// WAL file in its WAL staging directory. This WAL file is to be included in the next snapshot.
//
// This is because otherwise that WAL file would be missing from the series that was sent to the
// Snapshot Store, and this would result in a divergence between the main DB and that stored
// in the Snapshot store.
//
// The test then goes on to unblock the snapshot, confirm it completes next time, and that the
// Snapshot store has the right state. This is an important test of two WAL files being included
// in a snapshot.
//
// This is all an edge case, discovered by examining the Hashicorp Raft code, see:
// https://github.com/hashicorp/raft/blob/9e3b7155dd6f45b128d0679f22df32229319e81f/snapshot.go#L165
//
// This is very unlikely to be an issue in practice unless a snapshot is attempted immediately after
// a node joins a cluster, but before any other write traffic was sent to the cluster. All other error
// cases would be due to truly unexpected errors, but are handled similarly - keep the WAL until the
// next snapshot, and include it in that snapshot.
func Test_MultiNodeSnapshot_BlockedSnapshot(t *testing.T) {
	tests := []struct {
		name           string
		advance        func(t *testing.T, s *Store, insertRecord func(*Store, int))
		trailingLogs   uint64
		expectedJSON   string
		requireRestore bool
	}{
		{
			name: "mutating_write",
			advance: func(t *testing.T, s *Store, insertRecord func(*Store, int)) {
				insertRecord(s, 1)
			},
			trailingLogs: 0,
			expectedJSON: `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1001]]}]`,
		},
		{
			// A non-mutating command advances past the config entry while leaving the live WAL empty;
			// trailingLogs=1 forces the joining node to restore from the persisted snapshot chain.
			name: "non_mutating_command",
			advance: func(t *testing.T, s *Store, _ func(*Store, int)) {
				mustNoop(s, "advance-past-config")
				if fsutil.PathExistsWithData(s.walPath) {
					t.Fatalf("expected live SQLite WAL to be empty before persisting staged WAL")
				}
			},
			trailingLogs:   1,
			expectedJSON:   `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1000]]}]`,
			requireRestore: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Fire up first node and write one record.
			s0, ln := mustNewStore(t)
			s0.NoSnapshotOnClose = true
			s0.SnapshotReapThreshold = 20
			defer ln.Close()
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
			er := executeRequestFromString(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`, false, false)
			_, _, err := s0.Execute(context.Background(), er)
			if err != nil {
				t.Fatalf("failed to execute on single node: %s", err.Error())
			}

			// Create a convenience function to insert a record.
			insertRecord := func(s *Store, n int) {
				t.Helper()
				stmts := make([]string, 0, n)
				for range n {
					stmts = append(stmts, `INSERT INTO foo(name) VALUES("fiona")`)
				}
				er = executeRequestFromStrings(stmts, false, false)
				_, _, err = s.Execute(context.Background(), er)
				if err != nil {
					t.Fatalf("failed to execute on single node: %s", err.Error())
				}
			}

			// Snapshot first node, then insert records.
			if err := s0.Snapshot(0); err != nil {
				t.Fatalf("failed to snapshot single-node store: %s", err.Error())
			}
			insertRecord(s0, 1000) // Need a larger number to ensure multiple pages are modified and bring out the issue.

			// Fire up second node.
			s1, ln1 := mustNewStore(t)
			defer ln1.Close()
			if err := s1.Open(); err != nil {
				t.Fatalf("failed to open single-node store: %s", err.Error())
			}
			defer s1.Close(true)
			if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
				t.Fatalf("failed to join single-node store: %s", err.Error())
			}
			if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
				t.Fatalf("Error waiting for leader: %s", err)
			}

			// Snapshotting should fail due to the config-change record at the head of the log.
			err = s0.Snapshot(0)
			if err == nil {
				t.Fatalf("expected error when snapshotting multi-node store immediately after joining")
			}
			if !strings.Contains(err.Error(), "wait until the configuration entry at") {
				t.Fatalf("expected error to contain 'wait until the configuration entry at', got %s", err.Error())
			}

			// Since Snapshotting failed, confirm that there is a WAL file in the staging directory.
			files, err := s0.StagedWALs()
			if err != nil {
				t.Fatalf("failed to list WAL files: %s", err.Error())
			}
			if len(files) != 1 {
				t.Fatalf("expected WAL file in staging directory, found none")
			}

			tc.advance(t, s0, insertRecord)

			qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, false, false)
			qr.Level = proto.ConsistencyLevel_STRONG
			r, _, _, err := s0.Query(context.Background(), qr)
			if err != nil {
				t.Fatalf("failed to query single node: %s", err.Error())
			}
			if got := asJSON(r); tc.expectedJSON != got {
				t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", tc.expectedJSON, got)
			}

			// Snapshotting should work now and drain the staged WAL directory via an incremental snapshot.
			beforeInc := s0.numIncSnapshots.Load()
			if err := s0.Snapshot(tc.trailingLogs); err != nil {
				t.Fatalf("failed to snapshot single-node store: %s", err.Error())
			}
			if got := s0.numIncSnapshots.Load(); got != beforeInc+1 {
				t.Fatalf("expected incremental snapshot count to advance from %d to %d, got %d", beforeInc, beforeInc+1, got)
			}
			files, err = s0.StagedWALs()
			if err != nil {
				t.Fatalf("failed to list staged WALs after snapshot: %s", err.Error())
			}
			if len(files) != 0 {
				t.Fatalf("expected staging directory to be empty after snapshot, got %d files", len(files))
			}

			// Fire up third node, which will join and catch up via the snapshot.
			beforeRestores := numRestores.Value()
			s2, ln2 := mustNewStore(t)
			defer ln2.Close()
			if err := s2.Open(); err != nil {
				t.Fatalf("failed to open single-node store: %s", err.Error())
			}
			defer s2.Close(true)
			if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
				t.Fatalf("failed to join single-node store: %s", err.Error())
			}
			if _, err := s2.WaitForLeader(10 * time.Second); err != nil {
				t.Fatalf("Error waiting for leader: %s", err)
			}

			// Check that the joining node eventually gets the right records.
			testPoll(t, func() bool {
				if tc.requireRestore && numRestores.Value() <= beforeRestores {
					return false
				}
				qr := queryRequestFromString("SELECT COUNT(*) FROM foo", false, true, false)
				qr.Level = proto.ConsistencyLevel_NONE
				r, _, _, err := s2.Query(context.Background(), qr)
				if err != nil {
					t.Fatalf("failed to query single node: %s", err.Error())
				}
				return asJSON(r) == tc.expectedJSON
			}, 100*time.Millisecond, 5*time.Second)
		})
	}
}

func Test_MultiNodeDBAppliedIndex(t *testing.T) {
	// This test expects s0 to stay leader throughout. Use Raft's default
	// timeouts so a brief CI stall doesn't trigger an election.
	newStore := func() (*Store, net.Listener) {
		s, ln := mustNewStore(t)
		s.HeartbeatTimeout = 0
		s.ElectionTimeout = 0
		s.LeaderLeaseTimeout = 0
		return s, ln
	}

	s0, ln0 := newStore()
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

	// Join a second node to the first.
	s1, ln1 := newStore()
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	_, err := s1.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to wait for leader on follower: %s", err.Error())
	}

	// Check that the DBAppliedIndex is the same on both nodes.
	if s0.DBAppliedIndex() != s1.DBAppliedIndex() {
		t.Fatalf("applied index mismatch")
	}

	// Write some data, and check that the DBAppliedIndex remains the same on both nodes.
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(2, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(3, "fiona")`,
	}, false, false)
	_, idx, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	testPoll(t, func() bool {
		return idx <= s0.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s1.DBAppliedIndex()
	}, 250*time.Millisecond, 3*time.Second)

	// Create a third node, make sure it joins the cluster, and check that the DBAppliedIndex
	// is correct.
	s2, ln2 := newStore()
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s2.Close(true)
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	_, err = s2.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to wait for leader on follower: %s", err.Error())
	}
	testPoll(t, func() bool {
		return s0.DBAppliedIndex() == s2.DBAppliedIndex()

	}, 250*time.Millisecond, 3*time.Second)

	// Noop, then snapshot, truncating all logs. Then have another node join the cluster.
	if af, err := s0.Noop("don't care"); err != nil || af.Error() != nil {
		t.Fatalf("failed to noop on single node: %s", err.Error())
	}
	if err := s0.Snapshot(1); err != nil {
		t.Fatalf("failed to snapshot single-node store: %s", err.Error())
	}
	s3, ln3 := newStore()
	defer ln3.Close()
	if err := s3.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s3.Close(true)
	if err := s0.Join(joinRequest(s3.ID(), s3.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	_, err = s3.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to wait for leader on follower: %s", err.Error())
	}
	testPoll(t, func() bool {
		return s0.DBAppliedIndex() <= s3.DBAppliedIndex()
	}, 250*time.Millisecond, 5*time.Second)

	// Write one last row, and everything should be in sync.
	er = executeRequestFromStrings([]string{
		`INSERT INTO foo(id, name) VALUES(4, "fiona")`,
	}, false, false)
	_, idx, err = s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}
	testPoll(t, func() bool {
		return idx <= s0.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	testPoll(t, func() bool {
		i := s0.DBAppliedIndex()
		return i == s1.DBAppliedIndex() &&
			i == s2.DBAppliedIndex() &&
			i == s3.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)
}

func Test_MultiNodeJoinRemove(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s1.Bootstrap(NewServer(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}

	// Get sorted list of cluster nodes.
	storeNodes := []string{s0.ID(), s1.ID()}
	sort.StringSlice(storeNodes).Sort()

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	_, err := s1.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to get leader address on follower: %s", err.Error())
	}

	nodes, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes: %s", err.Error())
	}

	if len(nodes) != len(storeNodes) {
		t.Fatalf("size of cluster is not correct")
	}
	if storeNodes[0] != nodes[0].ID || storeNodes[1] != nodes[1].ID {
		t.Fatalf("cluster does not have correct nodes")
	}

	// Should time out waiting for removal of other node
	err = s0.WaitForRemoval(s1.ID(), time.Second)
	// if err is nil then fail the test
	if err == nil {
		t.Fatalf("no error waiting for removal of nonexistent node")
	}
	if !errors.Is(err, ErrWaitForRemovalTimeout) {
		t.Fatalf("waiting for removal resulted in wrong error: %s", err.Error())
	}

	// Remove a node.
	if err := s0.Remove(context.Background(), removeNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to remove %s from cluster: %s", s1.ID(), err.Error())
	}

	nodes, err = s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post remove: %s", err.Error())
	}
	if len(nodes) != 1 {
		t.Fatalf("size of cluster is not correct post remove")
	}
	if s0.ID() != nodes[0].ID {
		t.Fatalf("cluster does not have correct nodes post remove")
	}

	// Should be no error now waiting for removal of other node
	err = s0.WaitForRemoval(s1.ID(), time.Second)
	// if err is nil then fail the test
	if err != nil {
		t.Fatalf("error waiting for removal of removed node")
	}
}

func Test_MultiNodeStepdown(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	// Raft uses the outgoing leader's election timeout as the transfer deadline.
	s0.ElectionTimeout = 10 * time.Second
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s2.Close(true)

	// Form the 3-node cluster
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s2.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Telling a follower to step down should fail.
	if err := s1.Stepdown(true, ""); err != ErrNotLeader {
		t.Fatalf("expected ErrNotLeader when follower is told to step down")
	}

	// Tell leader to step down. After this finishes there should be a new Leader.
	if err := s0.Stepdown(true, ""); err != nil {
		t.Fatalf("leader failed to step down: %s", err.Error())
	}

	check := func() bool {
		leader, err := s1.WaitForLeader(10 * time.Second)
		if err != nil || leader == s0.Addr() {
			return false
		}
		return true
	}
	testPoll(t, check, 250*time.Millisecond, 10*time.Second)
}

func Test_MultiNodeStepdownTargetNode(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s0.Close(true)

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s2.Close(true)

	// Join stores
	if err := s0.Bootstrap(NewServer(s0.ID(), s0.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}
	if _, err := s0.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Join the second node to the cluster
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Join the third node to the cluster
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s2.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	if f, err := s2.Noop("don't care"); err != nil && f.Error() != nil {
		t.Fatalf("failed to noop on single node")
	}

	// Get the leader's commit index, and ensure all nodes have the same one.
	// This should ensure every node has every log, and that each node can
	// become leader.
	leader, err := s0.Leader()
	if err != nil {
		t.Fatalf("failed to get leader address: %s", err.Error())
	}
	if leader.ID != s0.ID() {
		t.Fatalf("expected leader to be s0, got %s", leader.ID)
	}
	idx, err := s0.LeaderCommitIndex()
	if err != nil {
		t.Fatalf("failed to get leader commit index: %s", err.Error())
	}
	if err := s1.WaitForCommitIndex(idx, 5*time.Second); err != nil {
		t.Fatalf("failed to wait for commit index on follower: %s", err.Error())
	}
	if err := s2.WaitForCommitIndex(idx, 5*time.Second); err != nil {
		t.Fatalf("failed to wait for commit index on follower: %s", err.Error())
	}

	// Test stepdown with invalid node ID
	if err := s0.Stepdown(true, "nonexistent-node"); err != ErrNodeNotFound {
		t.Fatalf("expected error when stepping down to nonexistent node")
	}

	// Test stepdown with leader ID, which should fail.
	if err := s0.Stepdown(true, leader.ID); err == nil {
		t.Fatalf("expected error when stepping down to Leader's own node ID")
	}

	// Test stepdown with specific target node, and verify it becomes leader.
	followers, err := s0.Followers()
	if err != nil {
		t.Fatalf("failed to get followers: %s", err.Error())
	}
	if len(followers) != 2 {
		t.Fatalf("expected two followers")
	}
	if err := s0.Stepdown(true, followers[0].ID); err != nil {
		t.Fatalf("leader failed to step down to specific node: %s", err.Error())
	}
	check := func(failed bool) bool {
		leader, err := s1.WaitForLeader(10 * time.Second)
		if err != nil || leader != followers[0].Addr {
			if failed {
				t.Fatalf("stepdown didn't complete successfully, error: %v, leader: %s", err, leader)
			}
			return false
		}
		return true
	}
	testPollLog(t, check, 250*time.Millisecond, 10*time.Second)
}

func Test_MultiNodeStoreNotifyBootstrap(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	if err := s0.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s0.Close(true)

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s2.Close(true)

	s0.BootstrapExpect = 3
	if err := s0.Notify(notifyRequest(s0.ID(), ln0.Addr().String())); err != nil {
		t.Fatalf("failed to notify store: %s", err.Error())
	}
	if err := s0.Notify(notifyRequest(s0.ID(), ln0.Addr().String())); err != nil {
		t.Fatalf("failed to notify store -- not idempotent: %s", err.Error())
	}
	if err := s0.Notify(notifyRequest(s1.ID(), ln1.Addr().String())); err != nil {
		t.Fatalf("failed to notify store: %s", err.Error())
	}
	if err := s0.Notify(notifyRequest(s2.ID(), ln2.Addr().String())); err != nil {
		t.Fatalf("failed to notify store: %s", err.Error())
	}

	// Check that the cluster bootstrapped properly.
	reportedLeaders := make([]string, 3)
	for i, n := range []*Store{s0, s1, s2} {
		check := func() bool {
			nodes, err := n.Nodes()
			return err == nil && len(nodes) == 3
		}
		testPoll(t, check, 250*time.Millisecond, 10*time.Second)

		var err error
		reportedLeaders[i], err = n.WaitForLeader(10 * time.Second)
		if err != nil {
			t.Fatalf("failed to get leader on node %d (id=%s): %s", i, n.raftID, err.Error())
		}
	}
	if reportedLeaders[0] != reportedLeaders[1] || reportedLeaders[0] != reportedLeaders[2] {
		t.Fatalf("leader not the same on each node")
	}

	// Calling Notify() on a node that is part of a cluster should
	// be a no-op.
	if err := s0.Notify(notifyRequest(s1.ID(), ln1.Addr().String())); err != nil {
		t.Fatalf("failed to notify store that is part of cluster: %s", err.Error())
	}
}

// Test_MultiNodeStoreAutoRestoreBootstrap tests that a cluster will
// bootstrap correctly when each node is supplied with an auto-restore
// file. Only one node should be able to restore from the file.
func Test_MultiNodeStoreAutoRestoreBootstrap(t *testing.T) {
	ResetStats()
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	s2, ln2 := mustNewStore(t)
	defer ln2.Close()

	path0 := mustCopyFileToTempFile(t, filepath.Join("testdata", "load.sqlite"))
	path1 := mustCopyFileToTempFile(t, filepath.Join("testdata", "load.sqlite"))
	path2 := mustCopyFileToTempFile(t, filepath.Join("testdata", "load.sqlite"))

	s0.SetRestorePath(path0)
	s1.SetRestorePath(path1)
	s2.SetRestorePath(path2)

	for i, s := range []*Store{s0, s1, s2} {
		if err := s.Open(); err != nil {
			t.Fatalf("failed to open store %d: %s", i, err.Error())
		}
		defer s.Close(true)
	}

	// Trigger a bootstrap.
	s0.BootstrapExpect = 3
	for _, s := range []*Store{s0, s1, s2} {
		if err := s0.Notify(notifyRequest(s.ID(), s.ly.Addr().String())); err != nil {
			t.Fatalf("failed to notify store: %s", err.Error())
		}
	}

	// Wait for the cluster to bootstrap.
	_, err := s0.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to get leader: %s", err.Error())
	}

	// Poll until the node is ready, which indicates the auto-restore
	// has completed and the restoreDoneCh has been closed.
	testPoll(t, s0.Ready, 250*time.Millisecond, 10*time.Second)

	qr := queryRequestFromString("SELECT * FROM foo WHERE id=2", false, true, false)
	r, _, _, err := s0.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query single node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[2,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	if fsutil.PathExists(path0) || fsutil.PathExists(path1) || fsutil.PathExists(path2) {
		t.Fatalf("an auto-restore file was not removed")
	}

	numAuto := numAutoRestores.Value()
	numAutoSkipped := numAutoRestoresSkipped.Value()
	if exp, got := int64(1), numAuto; exp != got {
		t.Fatalf("unexpected number of auto-restores\nexp: %d\ngot: %d", exp, got)
	}
	if exp, got := int64(2), numAutoSkipped; exp != got {
		t.Fatalf("unexpected number of auto-restores skipped\nexp: %d\ngot: %d", exp, got)
	}
}

func Test_MultiNodeJoinNonVoter_ChangedIDAddrSame(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), false)); err != nil {
		t.Fatalf("failed to join non-voter: %s", err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	nodes, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes: %s", err.Error())
	}
	if len(nodes) != 2 || !Servers(nodes).Contains(s1.ID()) {
		t.Fatalf("cluster does not have correct nodes before rejoin")
	}

	// Rejoining with the new ID must remove the old member at that address.
	newID := s1.ID() + "-new"
	if err := s0.Join(joinRequest(newID, s1.Addr(), false)); err != nil {
		t.Fatalf("failed to rejoin non-voter with changed ID: %s", err.Error())
	}
	if err := s0.WaitForRemoval(s1.ID(), time.Second); err != nil {
		t.Fatalf("error waiting for removal of old ID: %s", err.Error())
	}

	storeNodes := []string{s0.ID(), newID}
	sort.StringSlice(storeNodes).Sort()
	nodes, err = s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post rejoin: %s", err.Error())
	}
	if len(nodes) != len(storeNodes) {
		t.Fatalf("size of cluster is not correct post rejoin")
	}
	if storeNodes[0] != nodes[0].ID || storeNodes[1] != nodes[1].ID {
		t.Fatalf("cluster does not have correct nodes post rejoin")
	}
	for _, node := range nodes {
		if node.ID == newID && (node.Addr != s1.Addr() || node.Suffrage != proto.Suffrage_NON_VOTER) {
			t.Fatalf("non-voter has incorrect address or suffrage post rejoin")
		}
	}

	// Add a second non-voter, so that a single join can match two nodes of
	// its own type.
	otherID, otherAddr := "other", "127.0.0.1:2"
	if err := s0.Join(joinRequest(otherID, otherAddr, false)); err != nil {
		t.Fatalf("failed to join second non-voter: %s", err.Error())
	}
	nodes, err = s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post second non-voter join: %s", err.Error())
	}
	if len(nodes) != 3 {
		t.Fatalf("size of cluster is not correct post second non-voter join")
	}

	// A join must not replace a node of a different type, whether the match
	// is by ID or by address, nor replace more than one node, and must leave
	// the cluster unchanged.
	for _, tt := range []struct {
		name  string
		id    string
		addr  string
		voter bool
		err   error
	}{
		{"non-voter with voter's ID", s0.ID(), "127.0.0.1:1", false, ErrJoinSuffrageMismatch},
		{"non-voter with voter's address", "fresh", s0.Addr(), false, ErrJoinSuffrageMismatch},
		{"non-voter with voter's ID and non-voter's address", s0.ID(), s1.Addr(), false, ErrJoinSuffrageMismatch},
		{"voter with non-voter's ID", newID, "127.0.0.1:1", true, ErrJoinSuffrageMismatch},
		{"voter with non-voter's address", "fresh", s1.Addr(), true, ErrJoinSuffrageMismatch},
		{"non-voter with one non-voter's ID and another's address", newID, otherAddr, false, ErrJoinReplacesMultiple},
		{"non-voter with one non-voter's address and another's ID", otherID, s1.Addr(), false, ErrJoinReplacesMultiple},
	} {
		if err := s0.Join(joinRequest(tt.id, tt.addr, tt.voter)); !errors.Is(err, tt.err) {
			t.Fatalf("%s: expected %v, got %v", tt.name, tt.err, err)
		}
	}
	nodesPost, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post rejected joins: %s", err.Error())
	}
	if !reflect.DeepEqual(nodes, nodesPost) {
		t.Fatalf("cluster changed by rejected joins\nexp: %v\ngot: %v", nodes, nodesPost)
	}
}

// Test_MultiNodeDemote tests demoting a voting follower to a non-voter.
func Test_MultiNodeDemote(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	// Join the second node to the first as a voter.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && v
	}, 100*time.Millisecond, 5*time.Second)

	// A follower cannot demote anything.
	if err := s1.Demote(context.Background(), demoteNodeRequest(s0.ID())); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader demoting via follower, got: %v", err)
	}

	// Demote the follower via the leader.
	if err := s0.Demote(context.Background(), demoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to demote %s: %s", s1.ID(), err.Error())
	}

	// Leader's view of the cluster should show the follower as a non-voter,
	// and the cluster should still have both nodes.
	nodes, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post demote: %s", err.Error())
	}
	if len(nodes) != 2 {
		t.Fatalf("size of cluster is not correct post demote, got %d", len(nodes))
	}
	for _, n := range nodes {
		switch n.ID {
		case s0.ID():
			if n.Suffrage != proto.Suffrage_VOTER {
				t.Fatalf("leader should still be a voter")
			}
		case s1.ID():
			if n.Suffrage != proto.Suffrage_NON_VOTER {
				t.Fatalf("demoted node should be a non-voter, got %s", n.Suffrage)
			}
		default:
			t.Fatalf("unexpected node %s in cluster", n.ID)
		}
	}

	// The demoted node should learn of its new status via replication.
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && !v
	}, 100*time.Millisecond, 5*time.Second)

	// Demoting an already-demoted node is a no-op.
	if err := s0.Demote(context.Background(), demoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to demote already-demoted node %s: %s", s1.ID(), err.Error())
	}

	// Demoting a node that isn't in the cluster should fail.
	err = s0.Demote(context.Background(), demoteNodeRequest("nonexistent-node"))
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound demoting nonexistent node, got: %v", err)
	}

	// The non-voter can still be removed.
	if err := s0.Remove(context.Background(), removeNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to remove %s from cluster: %s", s1.ID(), err.Error())
	}
	nodes, err = s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post remove: %s", err.Error())
	}
	if len(nodes) != 1 || nodes[0].ID != s0.ID() {
		t.Fatalf("cluster does not have correct nodes post remove")
	}
}

// Test_MultiNodePromote tests promoting a non-voting follower to a voter.
func Test_MultiNodePromote(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	// Join the second node to the first as a non-voter.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), false)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && !v
	}, 100*time.Millisecond, 5*time.Second)

	// A follower cannot promote anything.
	if err := s1.Promote(context.Background(), promoteNodeRequest(s1.ID())); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader promoting via follower, got: %v", err)
	}

	// Promote the non-voter via the leader.
	if err := s0.Promote(context.Background(), promoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to promote %s: %s", s1.ID(), err.Error())
	}

	// Leader's view of the cluster should show both nodes as voters, and the
	// promoted node's address must be unchanged.
	nodes, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post promote: %s", err.Error())
	}
	if len(nodes) != 2 {
		t.Fatalf("size of cluster is not correct post promote, got %d", len(nodes))
	}
	for _, n := range nodes {
		if n.Suffrage != proto.Suffrage_VOTER {
			t.Fatalf("node %s should be a voter, got %s", n.ID, n.Suffrage)
		}
		if n.ID == s1.ID() && n.Addr != s1.Addr() {
			t.Fatalf("promoted node has wrong address, got %s, exp %s", n.Addr, s1.Addr())
		}
	}

	// The promoted node should learn of its new status via replication.
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && v
	}, 100*time.Millisecond, 5*time.Second)

	// Promoting an already-promoted node is a no-op.
	if err := s0.Promote(context.Background(), promoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to promote already-promoted node %s: %s", s1.ID(), err.Error())
	}

	// Promoting a node that isn't in the cluster should fail.
	err = s0.Promote(context.Background(), promoteNodeRequest("nonexistent-node"))
	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound promoting nonexistent node, got: %v", err)
	}

	// Demote and promote again, to check the round trip.
	if err := s0.Demote(context.Background(), demoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to demote %s: %s", s1.ID(), err.Error())
	}
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && !v
	}, 100*time.Millisecond, 5*time.Second)
	if err := s0.Promote(context.Background(), promoteNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to re-promote %s: %s", s1.ID(), err.Error())
	}
	testPoll(t, func() bool {
		v, err := s1.IsVoter()
		return err == nil && v
	}, 100*time.Millisecond, 5*time.Second)
}

func Test_MultiNodeJoinNonVoterRemove(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	// Get sorted list of cluster nodes.
	storeNodes := []string{s0.ID(), s1.ID()}
	sort.StringSlice(storeNodes).Sort()

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), false)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Check leader state on follower.
	got, err := s1.LeaderAddr()
	if err != nil {
		t.Fatalf("failed to get leader address: %s", err.Error())
	}
	if exp := s0.Addr(); got != exp {
		t.Fatalf("wrong leader address returned, got: %s, exp %s", got, exp)
	}
	id, err := waitForLeaderID(s1, 10*time.Second)
	if err != nil {
		t.Fatalf("failed to retrieve leader ID: %s", err.Error())
	}
	if got, exp := id, s0.raftID; got != exp {
		t.Fatalf("wrong leader ID returned, got: %s, exp %s", got, exp)
	}

	nodes, err := s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes: %s", err.Error())
	}

	if len(nodes) != len(storeNodes) {
		t.Fatalf("size of cluster is not correct")
	}
	if storeNodes[0] != nodes[0].ID || storeNodes[1] != nodes[1].ID {
		t.Fatalf("cluster does not have correct nodes")
	}

	// Remove the non-voter.
	if err := s0.Remove(context.Background(), removeNodeRequest(s1.ID())); err != nil {
		t.Fatalf("failed to remove %s from cluster: %s", s1.ID(), err.Error())
	}

	nodes, err = s0.Nodes()
	if err != nil {
		t.Fatalf("failed to get nodes post remove: %s", err.Error())
	}
	if len(nodes) != 1 {
		t.Fatalf("size of cluster is not correct post remove")
	}
	if s0.ID() != nodes[0].ID {
		t.Fatalf("cluster does not have correct nodes post remove")
	}
}

func Test_MultiNodeExecuteQuery(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s2.Close(true)

	// Join the second node to the first as a voting node.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Join the third node to the first as a non-voting node.
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), false)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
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

	// Wait until the log entries have been applied to the voting follower,
	// and then query.
	testPoll(t, func() bool {
		return idx <= s1.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	qr.Level = proto.ConsistencyLevel_WEAK
	_, _, _, err = s1.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("successfully queried non-leader node")
	}
	qr.Level = proto.ConsistencyLevel_STRONG
	_, _, _, err = s1.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("successfully queried non-leader node")
	}
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err = s1.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query follower node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Wait until the 3 log entries have been applied to the non-voting follower,
	// and then query.
	testPoll(t, func() bool {
		return 3 <= s2.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	qr.Level = proto.ConsistencyLevel_WEAK
	_, _, _, err = s1.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("successfully queried non-voting node with Weak")
	}
	qr.Level = proto.ConsistencyLevel_STRONG
	_, _, _, err = s1.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("successfully queried non-voting node with Strong")
	}
	qr.Level = proto.ConsistencyLevel_NONE
	r, _, _, err = s1.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query non-voting node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_MultiNodeExecuteQueryFreshness(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_NONE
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

	// Wait until the 3 log entries have been applied to the follower,
	// and then query.
	testPoll(t, func() bool {
		return 3 <= s1.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	// "Weak" consistency queries with 1 nanosecond freshness should pass, because freshness
	// is ignored in this case.
	qr.Level = proto.ConsistencyLevel_WEAK
	qr.Freshness = mustParseDuration("1ns").Nanoseconds()
	_, _, _, err = s0.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("Failed to ignore freshness if level is Weak: %s", err.Error())
	}
	qr.Level = proto.ConsistencyLevel_STRONG
	// "Strong" consistency queries with 1 nanosecond freshness should pass, because freshness
	// is ignored in this case.
	_, _, _, err = s0.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("Failed to ignore freshness if level is Strong: %s", err.Error())
	}

	// Kill leader.
	s0.Close(true)

	// "None" consistency queries should still work.
	qr.Level = proto.ConsistencyLevel_NONE
	qr.Freshness = 0
	r, _, _, err = s1.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query follower node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Wait for the freshness interval to pass.
	time.Sleep(mustParseDuration("1s"))

	// "None" consistency queries with 1 nanosecond freshness should fail, because at least
	// one nanosecond *should* have passed since leader died (surely!).
	qr.Level = proto.ConsistencyLevel_NONE
	qr.Freshness = mustParseDuration("1ns").Nanoseconds()
	_, _, _, err = s1.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("freshness violating query didn't return an error")
	}
	if err != ErrStaleRead {
		t.Fatalf("freshness violating query returned wrong error: %s", err.Error())
	}

	// Freshness of 0 is ignored.
	qr.Freshness = 0
	r, _, _, err = s1.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query follower node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// "None" consistency queries with 1 hour freshness should pass, because it should
	// not be that long since the leader died.
	qr.Freshness = mustParseDuration("1h").Nanoseconds()
	r, _, _, err = s1.Query(context.Background(), qr)
	if err != nil {
		t.Fatalf("failed to query follower node: %s", err.Error())
	}
	if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Check Stale-read detection works with Requests too.
	eqr := executeQueryRequestFromString("SELECT * FROM foo", proto.ConsistencyLevel_NONE,
		false, false, false)
	eqr.Freshness = mustParseDuration("1ns").Nanoseconds()
	_, _, _, err = s1.Request(context.Background(), eqr)
	if err == nil {
		t.Fatalf("freshness violating request didn't return an error")
	}
	if err != ErrStaleRead {
		t.Fatalf("freshness violating request returned wrong error: %s", err.Error())
	}
	eqr.Freshness = 0
	eqresp, _, _, err := s1.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("inactive freshness violating request returned an error")
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(eqresp); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_MultiNodeIsLeaderHasLeader(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s1.Bootstrap(NewServer(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to bootstrap single-node store: %s", err.Error())
	}

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	leader, err := s1.WaitForLeader(10 * time.Second)
	if err != nil {
		t.Fatalf("failed to get leader address on follower: %s", err.Error())
	}

	if !s0.HasLeader() {
		t.Fatalf("s0 does not have a leader")
	}
	if !s0.IsLeader() {
		t.Fatalf("s0 is not leader, leader is %s", leader)
	}
	if !s1.HasLeader() {
		t.Fatalf("s1 does not have a leader")
	}
	if s1.IsLeader() {
		t.Fatalf("s1 is leader, leader is %s", leader)
	}
}

func Test_MultiNodeStoreLogTruncation(t *testing.T) {
	s0, ln0 := mustNewStore(t)
	defer ln0.Close()
	s0.SnapshotThreshold = 4
	s0.SnapshotInterval = 100 * time.Millisecond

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

	nSnaps := numSnapshots.Value()

	// Write more than s.SnapshotThreshold statements.
	queries := []string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(2, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(3, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(4, "fiona")`,
		`INSERT INTO foo(id, name) VALUES(5, "fiona")`,
	}
	for i := range queries {
		_, _, err := s0.Execute(context.Background(), executeRequestFromString(queries[i], false, false))
		if err != nil {
			t.Fatalf("failed to execute on single node: %s", err.Error())
		}
	}

	// Wait for the snapshot to happen and log to be truncated.
	f := func() bool {
		return numSnapshots.Value() != nSnaps
	}
	testPoll(t, f, 100*time.Millisecond, 2*time.Second)

	// Do one more execute, to ensure there is at least one log not snapshotted.
	// Without this, there is no guarantee fsmIndex will be set on s1.
	_, _, err := s0.Execute(context.Background(), executeRequestFromString(`INSERT INTO foo(id, name) VALUES(6, "fiona")`, false, false))
	if err != nil {
		t.Fatalf("failed to execute on single node: %s", err.Error())
	}

	// Fire up new node and ensure it picks up all changes. This will
	// involve getting a snapshot and truncated log.
	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open single-node store: %s", err.Error())
	}
	defer s1.Close(true)

	// Join the second node to the first.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	testPoll(t, func() bool {
		qr := queryRequestFromString("SELECT count(*) FROM foo", false, true, false)
		qr.Level = proto.ConsistencyLevel_NONE
		r, _, _, err := s1.Query(context.Background(), qr)
		if err != nil {
			t.Fatalf("failed to query single node: %s", err.Error())
		}
		if exp, got := `["count(*)"]`, asJSON(r[0].Columns); exp != got {
			return false
		}
		if exp, got := `[[6]]`, asJSON(r[0].Values); exp != got {
			return false
		}
		return true
	}, 100*time.Millisecond, 5*time.Second)
}

func Test_MultiNodeExecuteQuery_Linearizable_AllUp(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s2.Close(true)

	// Join the second node to the first as a voting node.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Join the third node to the first as a voting node.
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Execute some data on the leader
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on leader: %s", err.Error())
	}

	// Perform a query with Linearizable optimization on all nodes
	var leaderCount int
	for _, s := range []*Store{s0, s1, s2} {
		if s.IsLeader() {
			leaderCount++
		}
		qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
		qr.Level = proto.ConsistencyLevel_LINEARIZABLE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			// if this node is not the leader, it will return an error
			if !s.IsLeader() {
				// follower nodes should return ErrNotLeader
				if !strings.Contains(err.Error(), "not leader") {
					t.Fatalf("unexpected error on follower node %s: %s", s.ID(), err.Error())
				}
				continue
			} else {
				t.Fatalf("failed to perform query with leader read optimization on a healthy cluster: %s", err.Error())
			}
		}

		// Check the results
		if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
		if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected 1 leader, got %d", leaderCount)
	}
}

func Test_MultiNodeExecuteQuery_Linearizable_Quorum(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s2.Close(true)

	// Join the second node to the first as a voting node.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Join the third node to the first as a voting node.
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Execute some data on the leader
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on leader: %s", err.Error())
	}

	// Kill one follower, still quorum
	if err := s2.Close(true); err != nil {
		t.Fatalf("failed to close node: %s", err.Error())
	}

	// Perform a query with Linearizable consistency on the remaining nodes
	var leaderCount int
	for _, s := range []*Store{s0, s1} {
		if s.IsLeader() {
			leaderCount++
		}
		qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
		qr.Level = proto.ConsistencyLevel_LINEARIZABLE
		r, _, _, err := s.Query(context.Background(), qr)
		if err != nil {
			// if this node is not the leader, it will return an error
			if !s.IsLeader() {
				// follower nodes should return ErrNotLeader
				if !strings.Contains(err.Error(), "not leader") {
					t.Fatalf("unexpected error on follower node %s: %s", s.ID(), err.Error())
				}
				continue
			} else {
				t.Fatalf("failed to perform query with Linearizable consistency on quorum: %s", err.Error())
			}
		}

		// Check the results
		if exp, got := `["id","name"]`, asJSON(r[0].Columns); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
		if exp, got := `[[1,"fiona"]]`, asJSON(r[0].Values); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected 1 leader, got %d", leaderCount)
	}
}

func Test_MultiNodeExecuteQuery_Linearizable_NoQuorum(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s2.Close(true)

	// Join the second node to the first as a voting node.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Join the third node to the first as a voting node.
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}

	// Execute some data on the leader
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on leader: %s", err.Error())
	}

	// Kill two followers, no quorum
	if err := s1.Close(true); err != nil {
		t.Fatalf("failed to close node: %s", err.Error())
	}
	if err := s2.Close(true); err != nil {
		t.Fatalf("failed to close node: %s", err.Error())
	}

	// Perform a query with Linearizable consistency on the remaining nodes
	// which should fail.
	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_LINEARIZABLE

	_, _, _, err = s0.Query(context.Background(), qr)
	if err == nil {
		t.Fatalf("expected query to fail, but it did not")
	}
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("unexpected error on leader: %s", err.Error())
	}
}

func Test_MultiNodeExecuteQuery_Linearizable_Concurrent(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)

	s2, ln2 := mustNewStore(t)
	defer ln2.Close()
	if err := s2.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s2.Close(true)

	// Join the second node to the first as a voting node.
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Join the third node to the first as a voting node.
	if err := s0.Join(joinRequest(s2.ID(), s2.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s2.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	// Execute some data on the leader
	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, _, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on leader: %s", err.Error())
	}

	time.Sleep(time.Second)

	// Perform a bunch of linearizable queries concurrently, to stress test
	// the system. Must be done on Leader.
	count := 100
	var wg sync.WaitGroup
	wg.Add(count)
	for range count {
		go func() {
			defer wg.Done()
			qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
			qr.Level = proto.ConsistencyLevel_LINEARIZABLE
			r, _, _, err := s0.Query(context.Background(), qr)
			if err != nil {
				t.Errorf("expected query to succeed, but it did not: %s", err.Error())
			}
			if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
				t.Errorf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
			}
		}()
	}
	wg.Wait()
	if s0.numLRUpgraded.Load() <= 0 {
		t.Fatalf("expected at least one linearizable query to be upgraded")
	}
}

// Test_MultiNodeRequest_AutoLevel checks that a Request at AUTO read consistency
// is handled using the level AUTO resolves to. On a Follower Store AUTO means
// WEAK, so that Store must refuse the read (so caller can redirect to Leader),
// just as Query does.
func Test_MultiNodeRequest_AutoLevel(t *testing.T) {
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

	s1, ln1 := mustNewStore(t)
	defer ln1.Close()
	if err := s1.Open(); err != nil {
		t.Fatalf("failed to open node for multi-node test: %s", err.Error())
	}
	defer s1.Close(true)
	if err := s0.Join(joinRequest(s1.ID(), s1.Addr(), true)); err != nil {
		t.Fatalf("failed to join to node at %s: %s", s0.Addr(), err.Error())
	}
	if _, err := s1.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("Error waiting for leader: %s", err)
	}

	er := executeRequestFromStrings([]string{
		`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`,
		`INSERT INTO foo(id, name) VALUES(1, "fiona")`,
	}, false, false)
	_, idx, err := s0.Execute(context.Background(), er)
	if err != nil {
		t.Fatalf("failed to execute on leader: %s", err.Error())
	}
	// The follower Store must hold the table, so that the read is classified as read-only
	// there rather than being refused as a write.
	testPoll(t, func() bool {
		return idx <= s1.DBAppliedIndex()
	}, 100*time.Millisecond, 5*time.Second)

	// The leader Store serves an AUTO read.
	eqr := executeQueryRequestFromString("SELECT * FROM foo", proto.ConsistencyLevel_AUTO,
		false, false, false)
	eqresp, _, _, err := s0.Request(context.Background(), eqr)
	if err != nil {
		t.Fatalf("failed to make AUTO request on leader: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(eqresp); exp != got {
		t.Fatalf("unexpected results for request\nexp: %s\ngot: %s", exp, got)
	}

	// Query on the voting follower Store refuses the read, and Request must agree.
	qr := queryRequestFromString("SELECT * FROM foo", false, false, false)
	qr.Level = proto.ConsistencyLevel_AUTO
	if _, _, _, err := s1.Query(context.Background(), qr); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader for AUTO query on follower, got: %v", err)
	}
	eqr = executeQueryRequestFromString("SELECT * FROM foo", proto.ConsistencyLevel_AUTO,
		false, false, false)
	if _, _, _, err := s1.Request(context.Background(), eqr); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader for AUTO request on follower, got: %v", err)
	}
}

// Disable the timers so each test controls when maintenance runs.
func openMaintenanceTestStore(t *testing.T) *Store {
	t.Helper()
	s, ln := mustNewStore(t)
	t.Cleanup(func() { ln.Close() })
	s.AutoOptimizeInterval = 0
	s.AutoVacInterval = 0
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(true) })
	return s
}

func newMaintenanceTestLeader(t *testing.T) *Store {
	t.Helper()
	leader := openMaintenanceTestStore(t)
	if err := leader.Bootstrap(NewServer(leader.ID(), leader.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	return leader
}

func joinMaintenanceTestFollower(t *testing.T, leader *Store) *Store {
	t.Helper()
	follower := openMaintenanceTestStore(t)
	if err := leader.Join(joinRequest(follower.ID(), follower.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	return follower
}

// executeTransaction returns the Raft index of the transaction applied on the leader.
func executeTransaction(t *testing.T, leader *Store, stmts ...string) uint64 {
	t.Helper()
	results, idx, err := leader.Execute(t.Context(), executeRequestFromStrings(stmts, false, true))
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range results {
		if r.GetE() == nil || r.GetE().GetError() != "" {
			t.Fatalf("statement %d failed: %s", i, asJSON(r))
		}
	}
	return idx
}

// executeAndWait sends a transaction through Raft and waits for both nodes to apply it.
func executeAndWait(t *testing.T, leader, follower *Store, stmts ...string) {
	t.Helper()
	idx := executeTransaction(t, leader, stmts...)
	testPoll(t, func() bool { return follower.DBAppliedIndex() == idx }, 10*time.Millisecond, 5*time.Second)
}

// localRows reads the node's own SQLite database, bypassing Store.Query.
func localRows(t *testing.T, s *Store, query string, want int) string {
	t.Helper()
	rows, err := s.db.QueryStringStmt(query)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != want {
		t.Fatalf("%s on node %s: expected %d rows, got %s", query, s.ID(), want, asJSON(rows))
	}
	return asJSON(rows[0].Values)
}
