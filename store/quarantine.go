package store

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	"github.com/rqlite/go-sqlite3"
	"github.com/rqlite/rqlite/v10/cmd"
	"github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// Quarantine records the first command a node could not safely apply.
type Quarantine struct {
	Version       int              `json:"version"`
	NodeID        string           `json:"node_id"`
	Time          time.Time        `json:"time"`
	RqliteVersion string           `json:"rqlite_version"`
	SQLiteVersion string           `json:"sqlite_version"`
	Error         string           `json:"error"`
	SQLiteError   *QuarantineError `json:"sqlite_error,omitempty"`
	Raft          QuarantineRaft   `json:"raft"`
}

// QuarantineError holds the SQLite and operating system codes for a failed command.
type QuarantineError struct {
	Code         int32 `json:"code"`
	ExtendedCode int32 `json:"extended_code"`
	SystemErrno  int32 `json:"system_errno"`
}

// QuarantineRaft identifies the failed entry and the node's progress at failure.
// CommitIndex and LastLogIndex are omitted when unavailable during startup.
type QuarantineRaft struct {
	FailedIndex         uint64 `json:"failed_index"`
	FailedTerm          uint64 `json:"failed_term"`
	LastSuccessfulApply uint64 `json:"last_successful_apply"`
	CommitIndex         uint64 `json:"commit_index,omitempty"`
	LastLogIndex        uint64 `json:"last_log_index,omitempty"`
	EntryFingerprint    string `json:"entry_fingerprint"`
}

// QuarantinePath returns the quarantine marker path for a node's data directory.
func QuarantinePath(dir string) string {
	return filepath.Join(dir, "raft", "quarantine.json")
}

// WriteQuarantine records the failure to apply l without replacing an existing
// marker. Even a partial file is retained so an interrupted write signals quarantine.
func WriteQuarantine(s *Store, err error, l *raft.Log) error {
	path := QuarantinePath(s.raftDir)
	f, openErr := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if openErr != nil {
		return openErr
	}

	// Fingerprint the one-byte Raft log type followed by the exact stored bytes.
	// This lets recovery tools verify the entry without storing SQL in the marker.
	h := sha256.New()
	h.Write([]byte{byte(l.Type)})
	h.Write(l.Data)
	q := Quarantine{
		Version:       1,
		NodeID:        s.raftID,
		Time:          time.Now().UTC(),
		RqliteVersion: cmd.Version,
		SQLiteVersion: db.DBVersion,
		Raft: QuarantineRaft{
			FailedIndex:         l.Index,
			FailedTerm:          l.Term,
			LastSuccessfulApply: s.fsmIdx.Load(),
			EntryFingerprint:    fmt.Sprintf("sha256:%x", h.Sum(nil)),
		},
	}
	if se := db.NewSQLiteErrorFromError(err); se != nil {
		// The driver message can include application data.
		q.Error = sqlite3.ErrNo(se.Code).Error()
		q.SQLiteError = &QuarantineError{
			Code:         se.Code,
			ExtendedCode: se.ExtendedCode,
			SystemErrno:  se.SystemErrno,
		}
	} else {
		q.Error = err.Error()
	}
	// Raft may invoke the FSM before Open has published the Raft instance.
	if s.open.Is() {
		q.Raft.CommitIndex = s.raft.CommitIndex()
		q.Raft.LastLogIndex = s.raft.LastIndex()
	}

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	// Sync the marker and its directory even if writing the full record failed.
	return errors.Join(enc.Encode(q), f.Sync(), f.Close(), fsutil.SyncDirParentMaybe(path))
}
