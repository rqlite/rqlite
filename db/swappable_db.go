package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"

	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// SwappableDB is a wrapper around DB that allows the underlying database to be swapped out
// in a thread-safe manner.
//
// A SwappableDB does not hand out connections. A connection held across calls
// would have to keep the swap lock for as long as it is held, so that a swap
// cannot close the database underneath it. Deciding when that is safe belongs
// to the caller that schedules writes, so for now every operation borrows a
// connection and returns it before the call ends.
type SwappableDB struct {
	db            *DB
	cfg           *Config
	checkpointMgr *CheckpointManager
	dbMu          sync.RWMutex
}

// OpenSwappable returns a new SwappableDB instance, which opens the database
// at the given path using a copy of the given configuration. The same copy
// is used again whenever the database is swapped.
func OpenSwappable(dbPath string, cfg *Config) (*SwappableDB, error) {
	db, err := OpenWithConfig(dbPath, cfg)
	if err != nil {
		return nil, err
	}

	mgr, err := NewCheckpointManager(db)
	if err != nil {
		return nil, fmt.Errorf("failed to create checkpoint manager: %s", err)
	}
	return &SwappableDB{
		db:            db,
		cfg:           db.cfg,
		checkpointMgr: mgr,
	}, nil
}

// swapOldSuffix is appended to the database path to name the files the
// existing database is moved to while a swap is in progress.
const swapOldSuffix = ".swap-old"

// Swap swaps the underlying database with that at the given path, opening it
// with the configuration the SwappableDB was opened with. The Swap operation
// may fail on some platforms if the file at path is open by another process.
// It is the caller's responsibility to ensure the file at path is not in use.
//
// If the new database cannot be installed, the existing database files are
// put back and reopened, so that a failed Swap leaves the SwappableDB as it
// was. An error is returned if that fails too.
func (s *SwappableDB) Swap(path string) error {
	if !IsValidSQLiteFile(path) {
		return fmt.Errorf("invalid SQLite data")
	}

	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("failed to close: %s", err)
	}

	// Move the existing database files aside rather than delete them, so they
	// can be put back if the swap fails.
	dbPath := s.db.Path()
	oldPath := dbPath + swapOldSuffix
	if err := renameFiles(dbPath, oldPath); err != nil {
		return errors.Join(fmt.Errorf("failed to set aside existing database files: %s", err), s.restore(dbPath, oldPath))
	}
	if err := fsutil.Rename(path, dbPath); err != nil {
		return errors.Join(fmt.Errorf("failed to rename database: %s", err), s.restore(dbPath, oldPath))
	}
	db, err := OpenWithConfig(dbPath, s.cfg)
	if err != nil {
		return errors.Join(fmt.Errorf("open SQLite file failed: %s", err), s.restore(dbPath, oldPath))
	}

	s.db = db
	if err := s.checkpointMgr.Close(); err != nil {
		return fmt.Errorf("failed to close checkpoint manager: %s", err)
	}
	mgr, err := NewCheckpointManager(db)
	if err != nil {
		return fmt.Errorf("failed to recreate checkpoint manager: %s", err)
	}
	s.checkpointMgr = mgr

	if err := RemoveFiles(oldPath); err != nil {
		return fmt.Errorf("failed to remove old database files: %s", err)
	}
	return nil
}

// restore undoes a failed swap: any database files installed at dbPath are
// removed, the files set aside at oldPath are moved back to dbPath, and the
// database at dbPath is reopened. The caller must hold dbMu.
func (s *SwappableDB) restore(dbPath, oldPath string) error {
	if err := RemoveFiles(dbPath); err != nil {
		return fmt.Errorf("failed to remove database files: %s", err)
	}
	if err := renameFiles(oldPath, dbPath); err != nil {
		return fmt.Errorf("failed to restore existing database files: %s", err)
	}
	db, err := OpenWithConfig(dbPath, s.cfg)
	if err != nil {
		return fmt.Errorf("failed to reopen existing database: %s", err)
	}
	s.db = db
	return nil
}

// renameFiles renames the SQLite database file at oldPath, along with its WAL
// and SHM files, to the corresponding names based on newPath. Files that do
// not exist are skipped.
func renameFiles(oldPath, newPath string) error {
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := fsutil.Rename(oldPath+suffix, newPath+suffix); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("failed to rename %s: %s", oldPath+suffix, err)
		}
	}
	return nil
}

// Close closes the underlying database.
func (s *SwappableDB) Close() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Close()
}

// Stats returns the underlying database's stats.
func (s *SwappableDB) Stats() (map[string]any, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Stats()
}

// Request calls Request on the underlying database.
func (s *SwappableDB) Request(req *command.Request, xTime bool) ([]*command.ExecuteQueryResponse, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Request(req, xTime)
}

// RequestWithContext calls RequestWithContext on the underlying database.
func (s *SwappableDB) RequestWithContext(ctx context.Context, req *command.Request, xTime bool) ([]*command.ExecuteQueryResponse, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.RequestWithContext(ctx, req, xTime)
}

// Execute calls Execute on the underlying database.
func (s *SwappableDB) Execute(ex *command.Request, xTime bool) ([]*command.ExecuteQueryResponse, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Execute(ex, xTime)
}

// ExecuteWithContext calls ExecuteWithContext on the underlying database.
func (s *SwappableDB) ExecuteWithContext(ctx context.Context, ex *command.Request, xTime bool) ([]*command.ExecuteQueryResponse, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.ExecuteWithContext(ctx, ex, xTime)
}

// Query calls Query on the underlying database.
func (s *SwappableDB) Query(q *command.Request, xTime bool) ([]*command.QueryRows, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Query(q, xTime)
}

// QueryWithContext calls QueryWithContext on the underlying database.
func (s *SwappableDB) QueryWithContext(ctx context.Context, q *command.Request, xTime bool) ([]*command.QueryRows, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.QueryWithContext(ctx, q, xTime)
}

// QueryStringStmt calls QueryStringStmt on the underlying database.
func (s *SwappableDB) QueryStringStmt(query string) ([]*command.QueryRows, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.QueryStringStmt(query)
}

// Backup calls Backup on the underlying database.
func (s *SwappableDB) Backup(path string, vacuum bool) (sz int64, retErr error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Backup(path, vacuum)
}

// Serialize calls Serialize on the underlying database.
func (s *SwappableDB) Serialize() ([]byte, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Serialize()
}

// StmtReadOnly calls StmtReadOnly on the underlying database.
func (s *SwappableDB) StmtReadOnly(sql string) (bool, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.StmtReadOnly(sql)
}

// Optimize calls Optimize on the underlying database.
func (s *SwappableDB) Optimize() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Optimize()
}

// SetSynchronousMode calls SetSynchronousMode on the underlying database.
func (s *SwappableDB) SetSynchronousMode(mode SynchronousMode) error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.SetSynchronousMode(mode)
}

// Path calls Path on the underlying database.
func (s *SwappableDB) Path() string {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Path()
}

// Dump calls Dump on the underlying database.
func (s *SwappableDB) Dump(w io.Writer, tableNames ...string) (int, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Dump(w, tableNames...)
}

// Vacuum calls Vacuum on the underlying database.
func (s *SwappableDB) Vacuum() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.Vacuum()
}

// FKEnabled calls FKEnabled on the underlying database.
func (s *SwappableDB) FKEnabled() bool {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.FKEnabled()
}

// WALEnabled calls WALEnabled on the underlying database.
func (s *SwappableDB) WALEnabled() bool {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.WALEnabled()
}

// DBLastModified calls DBLastModified on the underlying database.
func (s *SwappableDB) DBLastModified() (time.Time, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.DBLastModified()
}

// FileSize calls FileSize on the underlying database.
func (s *SwappableDB) FileSize() (int64, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.FileSize()
}

// WALSize calls WALSize on the underlying database.
func (s *SwappableDB) WALSize() (int64, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.WALSize()
}

// ColumnNames returns the column names for the given table from the underlying database.
func (s *SwappableDB) ColumnNames(table string) ([]string, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.db.ColumnNames(table)
}

// Checkpoint performs a checkpoint of the underlying database.
func (s *SwappableDB) Checkpoint(w io.Writer, timeout time.Duration) (*CheckpointManagerMeta, int64, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.checkpointMgr.Checkpoint(w, timeout)
}
