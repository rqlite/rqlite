package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/rqlite/raft-boltdb/v2"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/store"
	"github.com/rqlite/rqlite/v10/tcp"
	"go.etcd.io/bbolt"
)

// Test_OfflineOnly verifies that a running node, a missing database and a
// Bolt file without Raft state are rejected before any recovery prompts.
func Test_OfflineOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.db")
	if err := run("peers", dir, strings.NewReader(""), io.Discard); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing database: %v", err)
	}
	mustBeAbsent(t, path)
	db, err := bbolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := run("remediate", dir, strings.NewReader(""), io.Discard); !errors.Is(err, bbolt.ErrTimeout) {
		t.Errorf("expected the lock to prevent inspection, got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run("peers", dir, strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "invalid Raft storage") {
		t.Fatalf("non-Raft database: %v", err)
	}
	mustBeAbsent(t, filepath.Join(dir, peersPath))
}

// Test_Peers verifies that a single survivor becomes a voter and that
// multiple survivors can change addresses and voting roles.
func Test_Peers(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        []raft.Server
	}{
		{"single", "1\n2\n\n", []raft.Server{{ID: "two", Address: "two:4002", Suffrage: raft.Voter}}},
		{"multiple", "3\n1\n[::1]:4002\nn\n\ny\n", []raft.Server{
			{ID: "one", Address: "[::1]:4002", Suffrage: raft.Nonvoter},
			{ID: "two", Address: "two:4002", Suffrage: raft.Voter},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := mustCreateNode(t)
			input := tc.input + "write peers.json\n"
			if err := run("peers", dir, strings.NewReader(input), io.Discard); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, peersPath)
			config, err := raft.ReadConfigJSON(path)
			if err != nil || !reflect.DeepEqual(config.Servers, tc.want) {
				t.Fatalf("got %+v, %v, want %+v", config, err, tc.want)
			}
			before := mustRead(t, path)
			if err := run("peers", dir, strings.NewReader("1\n1\n\nwrite peers.json\n"), io.Discard); err == nil || !bytes.Equal(before, mustRead(t, path)) {
				t.Fatal("existing peers file must be preserved")
			}
		})
	}
}

// Test_PeersInvalid verifies that cancelled and invalid configurations
// never leave a recovery instruction for the next startup.
func Test_PeersInvalid(t *testing.T) {
	dir := mustCreateNode(t)
	for name, input := range map[string]string{
		"cancel":            "4\n",
		"unknown member":    "1\n3\n",
		"no voters":         "3\n1\n\nn\n\nn\n",
		"duplicate address": "3\n1\n\n\none:4002\n",
		"duplicate member":  "2\n1\n1,1\n",
		"missing local":     "2\n1\n2\n",
		"bad port":          "1\n1\nhost:66666\n",
		"wildcard":          "1\n1\n0.0.0.0:4002\n",
	} {
		t.Run(name, func(t *testing.T) {
			if err := run("peers", dir, strings.NewReader(input+"write peers.json\n"), io.Discard); err == nil {
				t.Fatal("accepted invalid input")
			}
			mustBeAbsent(t, filepath.Join(dir, peersPath))
		})
	}
}

// Test_Members verifies that a snapshot supersedes older membership
// entries and that newer log entries supersede the snapshot.
func Test_Members(t *testing.T) {
	dir := mustCreateNode(t)
	logs, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	n := &node{first: 1, last: 4, snapshot: 2, config: raft.Configuration{Servers: []raft.Server{{ID: "from-snapshot"}}}}
	got, err := n.members(logs)
	if err != nil || !reflect.DeepEqual(got, n.config.Servers) {
		t.Fatalf("got %v, %v", got, err)
	}
	n.snapshot = 0
	got, err = n.members(logs)
	if err != nil || len(got) != 2 || got[0].ID != "one" {
		t.Fatalf("got %v, %v", got, err)
	}
}

// Test_Remediate verifies that confirmation saves a complete backup, marks
// only the failed batch for skipping, and clears quarantine.
func Test_Remediate(t *testing.T) {
	dir := mustCreateNode(t)
	mustQuarantine(t, dir)
	mustWrite(t, filepath.Join(dir, "clean_snapshot"), []byte("old"))
	before := mustRead(t, filepath.Join(dir, "raft.db"))
	marker := mustRead(t, filepath.Join(dir, quarantinePath))
	var out bytes.Buffer
	if err := run("remediate", dir, strings.NewReader("2\nskip 3\n"), &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Transaction", "Yes", "INSERT INTO foo", "named", "secret", "DELETE FROM foo", `Type "skip 3"`, "Backup complete:", "Verified skip_apply at index 3"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
	backup, err := filepath.Glob(dir + ".backup-*/data")
	if err != nil || len(backup) != 1 {
		t.Fatalf("backup: %v, %v", backup, err)
	}
	if !bytes.Equal(before, mustRead(t, filepath.Join(backup[0], "raft.db"))) ||
		!bytes.Equal(marker, mustRead(t, filepath.Join(backup[0], quarantinePath))) ||
		string(mustRead(t, filepath.Join(backup[0], "clean_snapshot"))) != "old" {
		t.Fatal("backup is incomplete")
	}
	for _, name := range []string{quarantinePath, peersPath, "clean_snapshot"} {
		mustBeAbsent(t, filepath.Join(dir, name))
	}
	mustMatchBackupLog(t, dir, backup[0], true)

	out.Reset()
	if err := run("inspect", dir, nil, &out); err != nil {
		t.Fatal(err)
	}
	report := strings.Join(strings.Fields(out.String()), " ")
	if !strings.Contains(report, "Marked skip_apply at index 3") || strings.Count(report, "Marked skip_apply") != 1 || strings.Contains(report, "secret") {
		t.Fatalf("unexpected inspection after repair: %s", report)
	}
}

// Test_RemediateRefusesUnsafeRepair verifies that incomplete evidence,
// cancelled repairs and backup failures preserve the original node.
func Test_RemediateRefusesUnsafeRepair(t *testing.T) {
	for _, tc := range []struct {
		name, answer, errExp string
	}{
		{"missing", "2\nskip 3\n", "reading quarantine"},
		{"partial", "2\nskip 3\n", "invalid quarantine"},
		{"version", "2\nskip 3\n", "unsupported"},
		{"fingerprint", "2\nskip 3\n", "fingerprint"},
		{"term", "2\nskip 3\n", "term"},
		{"peers", "2\nskip 3\n", "peers.json"},
		{"cancel", "\n", "cancelled"},
		{"wrong index", "2\nskip 4\n", "cancelled"},
		{"EOF", "2\nskip 3", "cancelled"},
		{"backup", "2\nskip 3\n", "backup failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := mustCreateNode(t)
			q := mustQuarantine(t, dir)
			path := filepath.Join(dir, quarantinePath)
			switch tc.name {
			case "missing":
				if err := fsutil.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "partial":
				mustWrite(t, path, []byte("{"))
			case "version", "fingerprint", "term":
				switch tc.name {
				case "version":
					q.Version++
				case "fingerprint":
					q.Raft.EntryFingerprint = "wrong"
				case "term":
					q.Raft.FailedTerm++
				}
				mustWriteMarker(t, dir, q)
			case "peers":
				mustWrite(t, filepath.Join(dir, peersPath), []byte("[]"))
			case "backup":
				if err := os.Symlink("raft.db", filepath.Join(dir, "link")); err != nil {
					t.Skip(err)
				}
			}
			before := mustRead(t, filepath.Join(dir, "raft.db"))
			marker, _ := os.ReadFile(path)
			err := run("remediate", dir, strings.NewReader(tc.answer), io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.errExp) {
				t.Fatalf("got %v, want %s", err, tc.errExp)
			}
			if !bytes.Equal(before, mustRead(t, filepath.Join(dir, "raft.db"))) {
				t.Fatal("Raft database changed")
			}
			if tc.name != "missing" && !bytes.Equal(marker, mustRead(t, path)) {
				t.Fatal("quarantine changed")
			}
		})
	}
}

// Test_RemediateChangedLog verifies that a new entry after confirmation
// invalidates the proposed skip and leaves quarantine in force.
func Test_RemediateChangedLog(t *testing.T) {
	dir := mustCreateNode(t)
	q := mustQuarantine(t, dir)
	logs, err := openLog(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	n, err := inspect(dir, logs)
	if err != nil {
		t.Fatal(err)
	}
	if err := logs.StoreLog(&raft.Log{Index: 5, Term: 3, Type: raft.LogNoop}); err != nil {
		t.Fatal(err)
	}
	if err := logs.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, quarantinePath)
	plan := repair{node: n, failure: q.Raft, marker: mustRead(t, path)}
	if err := plan.apply(io.Discard); err == nil || !strings.Contains(err.Error(), "changed since inspection") {
		t.Fatalf("expected stale repair to fail, got %v", err)
	}
	if !bytes.Equal(mustRead(t, path), plan.marker) {
		t.Fatal("quarantine changed")
	}
	logs, err = openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	if last, err := logs.LastIndex(); err != nil || last != 5 {
		t.Fatalf("log changed, last index %d, %v", last, err)
	}
}

// Test_RemediateRestart verifies that normal startup after remediation
// restores a snapshot and replays writes on both sides of the failed batch.
func Test_RemediateRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	s := mustOpenStore(t, dir)
	if err := s.Bootstrap(store.NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	mustExecute(t, s, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
	if err := s.Snapshot(1); err != nil {
		t.Fatal(err)
	}
	mustExecute(t, s, "INSERT INTO foo VALUES(1)")
	index := mustExecute(t, s, "INSERT INTO foo VALUES(2)")
	mustExecute(t, s, "INSERT INTO foo VALUES(3)")
	if err := s.Close(true); err != nil {
		t.Fatal(err)
	}

	// Mark the middle write as failed to exercise recovery without exiting the test process.
	logs, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	var entry raft.Log
	if err := logs.GetLog(index, &entry); err != nil {
		t.Fatal(err)
	}
	if err := logs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.WriteQuarantine(s, errors.New("test failure"), &entry); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, quarantinePath)
	var q store.Quarantine
	if err := json.Unmarshal(mustRead(t, path), &q); err != nil {
		t.Fatal(err)
	}
	q.Raft.LastSuccessfulApply = index - 1
	mustWriteMarker(t, dir, q)
	if err := run("remediate", dir, strings.NewReader(fmt.Sprintf("2\nskip %d\n", index)), io.Discard); err != nil {
		t.Fatal(err)
	}
	s = mustOpenStore(t, dir)
	if _, err := s.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.Barrier(); err != nil {
		t.Fatal(err)
	}
	rows, _, _, err := s.Query(context.Background(), &proto.QueryRequest{
		Request: &proto.Request{Statements: []*proto.Statement{{Sql: "SELECT id FROM foo ORDER BY id"}}},
		Level:   proto.ConsistencyLevel_WEAK,
	})
	if err != nil || len(rows) != 1 || len(rows[0].Values) != 2 ||
		rows[0].Values[0].Parameters[0].GetI() != 1 || rows[0].Values[1].Parameters[0].GetI() != 3 {
		t.Fatalf("unexpected data after restart: %v, %v", rows, err)
	}
	mustExecute(t, s, "INSERT INTO foo VALUES(2)")
}

func run(command, dir string, in io.Reader, out io.Writer) error {
	c := console{in: bufio.NewReader(in), out: out}
	return c.run(command, dir)
}

func mustOpenStore(t *testing.T, dir string) *store.Store {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	s := store.New(&store.Config{Dir: dir, ID: "node", DBConf: store.NewDBConfig()}, tcp.NewLayer(ln, tcp.NewDialer(1, nil)))
	s.NoSnapshotOnClose = true
	s.HeartbeatTimeout = 100 * time.Millisecond
	s.ElectionTimeout = s.HeartbeatTimeout
	s.LeaderLeaseTimeout = s.HeartbeatTimeout
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(true) })
	return s
}

func mustExecute(t *testing.T, s *store.Store, sql string) uint64 {
	t.Helper()
	res, index, err := s.Execute(context.Background(), &proto.ExecuteRequest{Request: &proto.Request{Statements: []*proto.Statement{{Sql: sql}}}})
	if err != nil || len(res) != 1 || res[0].GetError() != "" || res[0].GetE().GetError() != "" {
		t.Fatalf("execute %s: %v, %v", sql, res, err)
	}
	return index
}

func mustCreateNode(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "node")
	if err := os.MkdirAll(filepath.Join(dir, "raft"), 0700); err != nil {
		t.Fatal(err)
	}
	logs, err := raftboltdb.NewBoltStore(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	config := raft.Configuration{Servers: []raft.Server{
		{ID: "one", Address: "one:4002", Suffrage: raft.Voter},
		{ID: "two", Address: "two:4002", Suffrage: raft.Nonvoter},
	}}
	m := command.NewRequestMarshaler()
	m.ForceCompression = true
	m.BatchThreshold = 1
	sub, compressed, err := m.Marshal(&proto.ExecuteQueryRequest{Request: &proto.Request{Transaction: true, Statements: []*proto.Statement{
		{Sql: "INSERT INTO foo VALUES(:named)", Parameters: []*proto.Parameter{{Name: "named", Value: &proto.Parameter_S{S: "secret"}}}},
		{Sql: "DELETE FROM foo"},
	}}})
	if err != nil || !compressed {
		t.Fatalf("compressing request: %v", err)
	}
	data, err := command.Marshal(&proto.Command{Type: proto.Command_COMMAND_TYPE_EXECUTE_QUERY, SubCommand: sub, Compressed: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := logs.StoreLogs([]*raft.Log{
		{Index: 1, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(config)},
		{Index: 2, Term: 2, Type: raft.LogNoop},
		{Index: 3, Term: 2, Type: raft.LogCommand, Data: data, Extensions: []byte("metadata"), AppendedAt: time.Now().UTC()},
		{Index: 4, Term: 2, Type: raft.LogCommand, Data: data},
	}); err != nil {
		t.Fatal(err)
	}
	if err := logs.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func mustQuarantine(t *testing.T, dir string) store.Quarantine {
	t.Helper()
	logs, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	var entry raft.Log
	if err := logs.GetLog(3, &entry); err != nil {
		t.Fatal(err)
	}
	q := store.Quarantine{Version: 1, NodeID: "one", Raft: store.QuarantineRaft{FailedIndex: 3, FailedTerm: 2, EntryFingerprint: store.EntryFingerprint(&entry)}}
	mustWriteMarker(t, dir, q)
	return q
}

func mustWriteMarker(t *testing.T, dir string, q store.Quarantine) {
	t.Helper()
	data, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, quarantinePath), data)
}

func mustWrite(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustBeAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: expected no file, got %v", path, err)
	}
}

func mustMatchBackupLog(t *testing.T, dir, backup string, marked bool) {
	t.Helper()
	mustHaveLastIndex(t, dir, 4)
	mustHaveLastIndex(t, backup, 4)
	live, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	original, err := openLog(backup, true)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	for i := uint64(1); i <= 4; i++ {
		var got, want raft.Log
		if err := live.GetLog(i, &got); err != nil {
			t.Fatal(err)
		}
		if err := original.GetLog(i, &want); err != nil {
			t.Fatal(err)
		}
		if marked && i == 3 {
			// Clearing the flag must recover the original compressed command exactly.
			var cmd proto.Command
			if err := command.Unmarshal(got.Data, &cmd); err != nil {
				t.Fatal(err)
			}
			if !cmd.SkipApply {
				t.Fatal("failed batch is missing skip_apply")
			}
			cmd.SkipApply = false
			got.Data, err = command.Marshal(&cmd)
			if err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected change to log entry %d", i)
		}
	}
}
