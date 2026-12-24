package store

import (
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/metrics"
)

// FileMetrics reports the total size of the data directory and the individual
// SQLite, WAL, and Raft log file sizes in bytes. Reads before Open return ErrNotOpen.
func (s *Store) FileMetrics() metrics.Source {
	const (
		dir      = "dir_size"
		database = "database_size"
		wal      = "wal_size"
		raftLog  = "raft_log_size"
	)
	return metrics.Source{
		Namespace: "store.files",
		Fields: []metrics.Definition{
			{Name: dir, Type: metrics.Gauge, Unit: metrics.Bytes, Description: "Total size of all files in the data directory and its subdirectories."},
			{Name: database, Type: metrics.Gauge, Unit: metrics.Bytes, Description: "Current size of the SQLite database file on disk, excluding the WAL."},
			{Name: wal, Type: metrics.Gauge, Unit: metrics.Bytes, Description: "Current size of the SQLite WAL file on disk, or zero if absent."},
			{Name: raftLog, Type: metrics.Gauge, Unit: metrics.Bytes, Description: "Current size of the Raft log BoltDB file on disk, including reusable space."},
		},
		Read: func() (map[string]any, error) {
			if !s.open.Is() {
				return nil, ErrNotOpen
			}
			dbSize, err := s.db.FileSize()
			if err != nil {
				return nil, err
			}
			walSize, err := s.db.WALSize()
			if err != nil {
				return nil, err
			}
			logSize, err := fsutil.FileSize(s.raftDBPath)
			if err != nil {
				return nil, err
			}
			values := map[string]any{database: dbSize, wal: walSize, raftLog: logSize}
			// An unreadable subdirectory should only leave a gap in the total.
			if size, err := fsutil.DirSize(s.raftDir); err == nil {
				values[dir] = size
			}
			return values, nil
		},
	}
}

// RaftMetrics returns a metric source for local Raft progress. It does not
// query SQLite or contact other nodes and can be created before Open.
func (s *Store) RaftMetrics() metrics.Source {
	const (
		role    = "role"
		term    = "term"
		commit  = "commit_index"
		applied = "applied_index"
	)
	return metrics.Source{
		Namespace: "raft",
		Fields: []metrics.Definition{
			{Name: role, Type: metrics.Info, Description: "Local Raft role."},
			{Name: term, Type: metrics.Gauge, Description: "Current election term observed by this node."},
			{Name: commit, Type: metrics.Gauge, Description: "Highest log index known to be committed on this node."},
			{Name: applied, Type: metrics.Gauge, Description: "Last log index sent to the local FSM. SQLite may still be processing it."},
		},
		Read: func() (map[string]any, error) {
			if !s.open.Is() {
				return nil, ErrNotOpen
			}
			// Read applied first so concurrent progress cannot make the
			// applied index appear ahead of the commit index.
			idx := s.raft.AppliedIndex()
			return map[string]any{
				role:    s.raft.State().String(),
				term:    s.raft.CurrentTerm(),
				commit:  s.raft.CommitIndex(),
				applied: idx,
			}, nil
		},
	}
}
