package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/rqlite/go-sqlite3"
	"github.com/rqlite/rqlite/v10/cmd"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	rlog "github.com/rqlite/rqlite/v10/store/log"
)

// Test_WriteQuarantine verifies that the marker identifies the failed entry
// and preserves wrapped SQLite error codes without exposing SQL or parameters.
func Test_WriteQuarantine(t *testing.T) {
	s := mustNewQuarantineStore(t)
	s.fsmIdx.Store(98)
	l := &raft.Log{Type: raft.LogCommand, Index: 103, Term: 12, Data: []byte("private SQL")}
	cause := fmt.Errorf("private parameter: %w", sqlite3.Error{
		Code: sqlite3.ErrIoErr, ExtendedCode: sqlite3.ErrIoErrWrite, SystemErrno: syscall.ENOSPC,
	})
	before := time.Now()
	if err := WriteQuarantine(s, cause, l); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.raftDir, "raft", "quarantine.json")
	data := mustReadFile(path)
	if bytes.Contains(data, []byte("private")) {
		t.Fatal("quarantine record contains application data")
	}
	var q Quarantine
	if err := json.Unmarshal(data, &q); err != nil {
		t.Fatal(err)
	}
	if q.Version != 1 || q.NodeID != s.raftID || q.RqliteVersion != cmd.Version || q.SQLiteVersion != db.DBVersion {
		t.Fatalf("unexpected node or version information: %+v", q)
	}
	if q.Time.Before(before) || q.Time.After(time.Now()) || q.Time.Location() != time.UTC {
		t.Fatalf("unexpected quarantine time: %v", q.Time)
	}
	want := QuarantineError{
		Code:         int32(sqlite3.ErrIoErr),
		ExtendedCode: int32(sqlite3.ErrIoErrWrite),
		SystemErrno:  int32(syscall.ENOSPC),
	}
	if q.Error != sqlite3.ErrIoErr.Error() || q.SQLiteError == nil || *q.SQLiteError != want {
		t.Fatalf("unexpected error: %q, %+v", q.Error, q.SQLiteError)
	}
	sum := sha256.Sum256(append([]byte{byte(l.Type)}, l.Data...))
	if q.Raft.FailedIndex != 103 || q.Raft.FailedTerm != 12 || q.Raft.LastSuccessfulApply != 98 ||
		q.Raft.EntryFingerprint != fmt.Sprintf("sha256:%x", sum) {
		t.Fatalf("unexpected Raft information: %+v", q.Raft)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("unexpected marker permissions: %v", info.Mode())
	}
}

// Test_WriteQuarantine_NonSQLiteError verifies that a command decoding failure
// retains its message and omits unavailable SQLite and Raft details.
func Test_WriteQuarantine_NonSQLiteError(t *testing.T) {
	s := mustNewQuarantineStore(t)
	cause := errors.New("failed to unmarshal command")
	if err := WriteQuarantine(s, cause, &raft.Log{Index: 5, Term: 2}); err != nil {
		t.Fatal(err)
	}
	data := mustReadFile(QuarantinePath(s.raftDir))
	// Check the field names an offline recovery tool will see.
	var record struct {
		Error string         `json:"error"`
		Raft  map[string]any `json:"raft"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.Error != cause.Error() || bytes.Contains(data, []byte("sqlite_error")) ||
		record.Raft["failed_index"] != float64(5) || record.Raft["failed_term"] != float64(2) ||
		record.Raft["commit_index"] != nil || record.Raft["last_log_index"] != nil {
		t.Fatalf("unexpected quarantine record: %s", data)
	}
}

// Test_WriteQuarantine_ExistingFile verifies that a second failure cannot
// overwrite the record of the first one.
func Test_WriteQuarantine_ExistingFile(t *testing.T) {
	s := mustNewQuarantineStore(t)
	path := QuarantinePath(s.raftDir)
	if err := WriteQuarantine(s, errors.New("first"), &raft.Log{Index: 5}); err != nil {
		t.Fatal(err)
	}
	first := mustReadFile(path)
	if err := WriteQuarantine(s, errors.New("second"), &raft.Log{Index: 6}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected existing file error, got %v", err)
	}
	if !bytes.Equal(first, mustReadFile(path)) {
		t.Fatal("original marker was overwritten")
	}
}

// Test_StoreOpenQuarantined verifies that even an incomplete marker prevents
// startup before Raft storage is created or a pending peers file is consumed.
func Test_StoreOpenQuarantined(t *testing.T) {
	for name, marker := range map[string]string{"empty": "", "partial": `{"version":`} {
		t.Run(name, func(t *testing.T) {
			s := mustNewQuarantineStore(t)
			path := QuarantinePath(s.raftDir)
			if err := os.WriteFile(path, []byte(marker), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(s.peersPath, []byte("[]"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := s.Open(); !errors.Is(err, ErrQuarantined) || !strings.Contains(err.Error(), path) {
				t.Fatalf("expected quarantine error with marker path, got %v", err)
			}
			if string(mustReadFile(path)) != marker || string(mustReadFile(s.peersPath)) != "[]" ||
				fsutil.PathExists(s.raftDBPath) {
				t.Fatal("opening quarantined Store changed recovery files or created Raft storage")
			}
		})
	}
}

// Test_StoreOpenAfterQuarantineRemoval verifies that a Store can open again
// once the operator has removed its quarantine marker.
func Test_StoreOpenAfterQuarantineRemoval(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := os.MkdirAll(filepath.Dir(s.peersPath), 0755); err != nil {
		t.Fatal(err)
	}
	if err := WriteQuarantine(s, errors.New("failed command"), &raft.Log{Index: 5}); err != nil {
		t.Fatal(err)
	}
	if err := s.Open(); !errors.Is(err, ErrQuarantined) {
		t.Fatalf("expected quarantine error, got %v", err)
	}
	if err := fsutil.Remove(QuarantinePath(s.raftDir)); err != nil {
		t.Fatal(err)
	}
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
}

// Test_StoreQuarantineFatalApply verifies that a fatal SQLite error records
// the failed Raft entry before exit and prevents restart. An unwritable
// marker must still leave the node stopped.
func Test_StoreQuarantineFatalApply(t *testing.T) {
	if dir := os.Getenv("RQLITE_TEST_QUARANTINE_DIR"); dir != "" {
		mustTriggerFatalApply(t, dir)
		t.Fatal("fatal command returned without terminating the node")
	}

	for _, name := range []string{"record", "write-failure"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^Test_StoreQuarantineFatalApply$")
			child.Env = append(os.Environ(), "RQLITE_TEST_QUARANTINE_DIR="+dir, "RQLITE_TEST_QUARANTINE_CASE="+name)
			out, err := child.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || !bytes.Contains(out, []byte("fatal error applying command at index")) {
				t.Fatalf("expected fatal apply exit, got %v\n%s", err, out)
			}
			if name == "write-failure" {
				if !bytes.Contains(out, []byte("failed to write quarantine marker")) {
					t.Fatalf("missing marker failure in log\n%s", out)
				}
				return
			}

			var q Quarantine
			if err := json.Unmarshal(mustReadFile(QuarantinePath(dir)), &q); err != nil {
				t.Fatal(err)
			}
			if q.SQLiteError == nil || q.SQLiteError.Code != int32(sqlite3.ErrCorrupt) ||
				q.SQLiteError.ExtendedCode != int32(sqlite3.ErrCorruptVTab) {
				t.Fatalf("unexpected SQLite error: %+v", q.SQLiteError)
			}
			// The only command after setup was the failed batch.
			logs, err := rlog.New(filepath.Join(dir, raftDBPath), false)
			if err != nil {
				t.Fatal(err)
			}
			last, err := logs.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			var entry raft.Log
			if err := logs.GetLog(last, &entry); err != nil {
				t.Fatal(err)
			}
			if err := logs.Close(); err != nil {
				t.Fatal(err)
			}
			if q.Raft.FailedIndex != last || q.Raft.FailedTerm != entry.Term || q.Raft.LastSuccessfulApply != last-1 ||
				q.Raft.CommitIndex != last || q.Raft.LastLogIndex != last {
				t.Fatalf("expected failure at index %d term %d, got %+v", last, entry.Term, q.Raft)
			}
			s, ln := mustNewStoreAtPathsLn("node1", dir, false)
			defer ln.Close()
			if err := s.Open(); !errors.Is(err, ErrQuarantined) {
				t.Fatalf("expected quarantine on restart, got %v", err)
			}
		})
	}
}

func mustTriggerFatalApply(t *testing.T, dir string) {
	t.Helper()
	s, ln := mustNewStoreAtPathsLn("node1", dir, false)
	defer ln.Close()
	// Fill the CDC channel with the setup batch. Publishing a partial batch
	// before quarantine would block the FSM indefinitely.
	s.cdcConf = &CDCConfig{}
	s.cdcOutCh = make(chan *proto.CDCIndexedEventGroup, 1)
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	setup, check := corruptIndexStatements()
	setup = append(setup, "CREATE TABLE data (id INTEGER PRIMARY KEY)", "INSERT INTO data VALUES (1)")
	results, _, err := s.Execute(context.Background(), executeRequestFromStrings(setup, false, false))
	if err != nil || len(results) != len(setup) || len(s.cdcOutCh) != 1 {
		t.Fatalf("setup failed: %v, %v", err, results)
	}
	for _, r := range results {
		if r.GetE().GetError() != "" {
			t.Fatal(r.GetE().GetError())
		}
	}
	if os.Getenv("RQLITE_TEST_QUARANTINE_CASE") == "write-failure" {
		if err := os.Mkdir(QuarantinePath(dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	batch := []string{"INSERT INTO data VALUES (2)", check}
	s.Execute(context.Background(), executeRequestFromStrings(batch, false, false))
}

func mustNewQuarantineStore(t *testing.T) *Store {
	t.Helper()
	s := New(&Config{Dir: t.TempDir(), ID: "node1"}, nil)
	if err := os.MkdirAll(filepath.Dir(s.peersPath), 0755); err != nil {
		t.Fatal(err)
	}
	return s
}
