package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/store"
)

// Test_Inspect verifies that local storage, membership and quarantine are
// reported without modifying files or revealing the command's bound values.
func Test_Inspect(t *testing.T) {
	dir := mustCreateNode(t)
	mustQuarantine(t, dir)
	mustWrite(t, filepath.Join(dir, peersPath), []byte("[]"))
	before := mustRead(t, filepath.Join(dir, "raft.db"))
	var out bytes.Buffer
	if err := run("inspect", dir, nil, &out); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(strings.Fields(out.String()), " ")
	for _, want := range []string{"Pending peers.json Yes", "Quarantined Yes", "Failed index 3", "Last log term 2", "Commands after snapshot 2", "two:4002 Nonvoter", "Available space", "Unavailable at failure"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in %s", want, text)
		}
	}
	if strings.Contains(text, "secret") || !bytes.Equal(before, mustRead(t, filepath.Join(dir, "raft.db"))) {
		t.Fatal("inspection exposed parameters or changed Raft storage")
	}
	mustBeAbsent(t, filepath.Join(dir, "wsnapshots"))
}

// Test_PeersSubset verifies that the local node must be included, invalid
// addresses can be corrected, and excluded members appear in the instructions.
func Test_PeersSubset(t *testing.T) {
	dir := mustCreateNode(t)
	var out bytes.Buffer
	input := "2\n2\n1\n2\ninvalid\nnew:4002\nwrite peers.json\n"
	if err := run("peers", dir, strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	conf, err := raft.ReadConfigJSON(filepath.Join(dir, peersPath))
	if err != nil || len(conf.Servers) != 1 || conf.Servers[0].ID != "two" || conf.Servers[0].Address != "new:4002" || conf.Servers[0].Suffrage != raft.Voter {
		t.Fatalf("unexpected configuration %+v, %v", conf, err)
	}
	text := strings.Join(strings.Fields(out.String()), " ")
	for _, want := range []string{"include this node", "reachable Raft", "Excluded members one", "Quorum 1", "Voter failures tolerated 0", "raft/peers.info"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in %s", want, text)
		}
	}
}

// Test_Retry verifies that a confirmed retry archives the original marker,
// leaves the Raft database byte-for-byte intact and forces a fresh restore.
func Test_Retry(t *testing.T) {
	dir := mustCreateNode(t)
	mustQuarantine(t, dir)
	path := filepath.Join(dir, quarantinePath)
	marker := mustRead(t, path)
	before := mustRead(t, filepath.Join(dir, "raft.db"))
	mustWrite(t, filepath.Join(dir, "clean_snapshot"), []byte("old"))
	if err := run("remediate", dir, strings.NewReader("1\nretry 4\n"), io.Discard); !errors.Is(err, errCancelled) {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, path), marker) {
		t.Fatal("changed marker after wrong confirmation")
	}
	if err := run("remediate", dir, strings.NewReader("1\nretry 3\n"), io.Discard); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "raft", "quarantine-retry-*.json"))
	if err != nil || len(files) != 1 || !bytes.Equal(mustRead(t, files[0]), marker) {
		t.Fatal("missing original marker archive")
	}
	if !bytes.Equal(before, mustRead(t, filepath.Join(dir, "raft.db"))) {
		t.Fatal("log changed during retry")
	}
	for _, path := range []string{quarantinePath, peersPath, "clean_snapshot"} {
		mustBeAbsent(t, filepath.Join(dir, path))
	}
}

// Test_AffectedEntries verifies that operators can inspect SQL and identify
// non-SQL changes and uncertain commitments before deciding against repair.
func Test_AffectedEntries(t *testing.T) {
	dir := mustCreateNode(t)
	q := mustQuarantine(t, dir)
	q.Raft.CommitIndex = 4
	mustWriteMarker(t, dir, q)
	db, err := openLog(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	load, err := command.Marshal(&proto.Command{Type: proto.Command_COMMAND_TYPE_LOAD})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.StoreLogs([]*raft.Log{
		{Index: 5, Term: 3, Type: raft.LogCommand, Data: load},
		{Index: 6, Term: 3, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(raft.Configuration{Servers: []raft.Server{{ID: "one", Address: "one:4002"}}})},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = run("remediate", dir, strings.NewReader("3\n4\n2\nq\n"), &out)
	if !errors.Is(err, errCancelled) {
		t.Fatal(err)
	}
	text := strings.Join(strings.Fields(out.String()), " ")
	for _, want := range []string{"Committed (FAILED)", "Membership change", "Database load", "Unknown (REVIEW)", "Set skip_apply at index 3", "Later entries unchanged 3", "Known committed 1", "Unknown commit status 2"} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in %s", want, text)
		}
	}
	if strings.Count(text, "INSERT INTO foo") != 3 {
		t.Error("expected the initial preview plus two SQL batches")
	}
	if got := committedThrough(store.QuarantineRaft{FailedIndex: 3}, 6); got != 3 {
		t.Fatalf("unknown commit index was interpreted as %d", got)
	}
}

// Test_SQLPreview verifies that terminal escapes are neutralized, SQL line
// breaks survive, large text is bounded and binary values show only their size.
func Test_SQLPreview(t *testing.T) {
	var out bytes.Buffer
	c := console{out: &out}
	req := &proto.Request{Statements: []*proto.Statement{{Sql: "SELECT\n  '\x1b[2J'", Parameters: []*proto.Parameter{
		{Value: &proto.Parameter_Y{Y: []byte("secret")}},
		{Value: &proto.Parameter_S{S: strings.Repeat("x", 2000)}},
	}}}}
	c.showSQL("Execute", req, false)
	text := out.String()
	if strings.Contains(text, "\x1b") || strings.Contains(text, "secret") || !strings.Contains(text, "6 bytes") || !strings.Contains(text, "SELECT\n      ") || !strings.Contains(text, "[truncated]") {
		t.Fatalf("unexpected preview %q", text)
	}
}

// Test_BackupLocation verifies that insufficient space and nested locations
// are refused, and a separate backup volume can be selected.
func Test_BackupLocation(t *testing.T) {
	dir := mustCreateNode(t)
	mustQuarantine(t, dir)
	if err := checkSpace(1025, 1024); err == nil {
		t.Fatal("accepted insufficient space")
	}
	c := console{out: io.Discard, backupDir: filepath.Join(dir, "raft")}
	if _, err := c.prepareBackup(dir); err == nil {
		t.Fatal("accepted nested backup")
	}
	c.backupDir = t.TempDir()
	c.in = bufio.NewReader(strings.NewReader("2\nskip 3\n"))
	if err := c.run("remediate", dir); err != nil {
		t.Fatal(err)
	}
	matches, err := filepath.Glob(filepath.Join(c.backupDir, "node.backup-*", "data", "raft.db"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("missing alternate backup %v, %v", matches, err)
	}
}

// Test_BackupVerification verifies that a readable backup with different
// Raft state cannot authorize a change to the failed command.
func Test_BackupVerification(t *testing.T) {
	p := mustPrepareRepair(t)
	dir := p.node.dir
	copyDB, err := openLog(p.target.Backup, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := copyDB.SetUint64([]byte("CurrentTerm"), 7); err != nil {
		t.Fatal(err)
	}
	if err := copyDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(io.Discard); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected verification failure, got %v", err)
	}
	mustMatchBackupLog(t, dir, p.target.Backup, false)
	if !bytes.Equal(p.marker, mustRead(t, filepath.Join(dir, quarantinePath))) {
		t.Fatal("quarantine changed")
	}
}

// Test_Resume verifies that interruption before or after marking the command
// requires a new confirmation and yields the same repaired log.
func Test_Resume(t *testing.T) {
	for _, stage := range []string{"before", "after"} {
		t.Run(stage, func(t *testing.T) {
			dir, backup := mustInterrupt(t, stage == "after")
			var out bytes.Buffer
			if err := run("inspect", dir, nil, &out); err != nil || !strings.Contains(out.String(), "Interrupted skip at index") {
				t.Fatalf("inspection: %v, %s", err, out.String())
			}
			if err := run("remediate", dir, strings.NewReader("q\n"), io.Discard); !errors.Is(err, errCancelled) {
				t.Fatal(err)
			}
			q, _, err := readIncident(dir)
			if err != nil || q.Pending == nil || q.Pending.Backup != backup {
				t.Fatal("pending state missing")
			}
			if err := run("remediate", dir, strings.NewReader("resume 3\n"), io.Discard); err != nil {
				t.Fatal(err)
			}
			mustBeAbsent(t, filepath.Join(dir, quarantinePath))
			mustMatchBackupLog(t, dir, backup, true)
		})
	}
}

// Test_ResumeRefusesMismatch verifies that an unreadable backup or a
// change to any log entry leaves the node quarantined.
func Test_ResumeRefusesMismatch(t *testing.T) {
	for name, idx := range map[string]uint64{"backup": 0, "earlier entry": 2, "marked command": 3, "later entry": 4} {
		t.Run(name, func(t *testing.T) {
			dir, backup := mustInterrupt(t, true)
			if idx == 0 {
				mustWrite(t, filepath.Join(backup, "raft.db"), []byte("invalid"))
			} else {
				logs, err := openLog(dir, false)
				if err != nil {
					t.Fatal(err)
				}
				var entry raft.Log
				if err := logs.GetLog(idx, &entry); err != nil {
					t.Fatal(err)
				}
				entry.Term++
				if err := logs.StoreLog(&entry); err != nil {
					t.Fatal(err)
				}
				if err := logs.Close(); err != nil {
					t.Fatal(err)
				}
			}
			before := mustRead(t, filepath.Join(dir, "raft.db"))
			err := run("remediate", dir, strings.NewReader("resume 3\n"), io.Discard)
			if err == nil || !strings.Contains(err.Error(), "cannot resume safely") {
				t.Fatalf("got %v", err)
			}
			if !bytes.Equal(before, mustRead(t, filepath.Join(dir, "raft.db"))) {
				t.Fatal("modified local log")
			}
			mustRead(t, filepath.Join(dir, quarantinePath))
		})
	}
}

// Test_ResumeRequiresSkipIntent verifies that an interrupted repair from
// an older tool cannot authorize skipping the failed command.
func Test_ResumeRequiresSkipIntent(t *testing.T) {
	p := mustPrepareRepair(t)
	p.target.Action = ""
	if err := p.recordIntent(); err != nil {
		t.Fatal(err)
	}
	dir := p.node.dir
	path := filepath.Join(dir, quarantinePath)
	before := mustRead(t, path)
	err := run("remediate", dir, strings.NewReader("resume 3\n"), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "unsupported or incomplete repair record") {
		t.Fatalf("unexpected result for an unknown repair: %v", err)
	}
	if !bytes.Equal(before, mustRead(t, path)) {
		t.Fatal("quarantine changed")
	}
	mustMatchBackupLog(t, dir, p.target.Backup, false)
}

func mustPrepareRepair(t *testing.T) *repair {
	t.Helper()
	dir := mustCreateNode(t)
	mustQuarantine(t, dir)
	logs, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	n, err := inspect(dir, logs)
	if err != nil {
		t.Fatal(err)
	}
	c := console{in: bufio.NewReader(strings.NewReader("2\nskip 3\n")), out: io.Discard}
	p, err := c.remediate(n, logs)
	if err != nil {
		t.Fatal(err)
	}
	if err := logs.Close(); err != nil {
		t.Fatal(err)
	}
	return p
}

func mustInterrupt(t *testing.T, marked bool) (string, string) {
	t.Helper()
	p := mustPrepareRepair(t)
	dir := p.node.dir
	logs, err := openLog(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	if marked {
		if err := p.markSkipped(logs, io.Discard); err != nil {
			t.Fatal(err)
		}
	} else if err := p.recordIntent(); err != nil {
		t.Fatal(err)
	}
	return dir, p.target.Backup
}

func mustHaveLastIndex(t *testing.T, dir string, want uint64) {
	t.Helper()
	logs, err := openLog(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	if got, err := logs.LastIndex(); err != nil || got != want {
		t.Fatalf("last index %d, %v, want %d", got, err, want)
	}
}
