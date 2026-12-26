package db

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/rqlite/rqlite/v10/db/wal"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// RetryableError is an error that indicates whether the failed operation
// can be safely retried.
type RetryableError interface {
	error
	Retryable() bool
}

// CheckpointBusyError is returned when a checkpoint operation is blocked by
// a concurrent read operation and fails to complete within the specified timeout,
// but leaves the database in a state where a future checkpoint attempt may be
// safely retried.
type CheckpointBusyError struct {
	msg string
}

func (e *CheckpointBusyError) Error() string   { return e.msg }
func (e *CheckpointBusyError) Retryable() bool { return true }

// CheckpointInvariantError is returned when a checkpoint operation fails due
// to an internal invariant violation. This is not retryable.
type CheckpointInvariantError struct {
	msg string
}

func (e *CheckpointInvariantError) Error() string   { return e.msg }
func (e *CheckpointInvariantError) Retryable() bool { return false }

var (
	// ErrFullSnapshotRequired means the next write may overwrite WAL frames
	// that were never captured in a usable incremental snapshot.
	ErrFullSnapshotRequired = errors.New("full snapshot required")

	// ErrDatabaseCheckpointBusy is returned when a checkpoint moved only some
	// of the WAL pages because a concurrent read blocked it. It is retryable.
	ErrDatabaseCheckpointBusy = &CheckpointBusyError{msg: "database checkpoint busy"}

	// ErrDatabaseCheckpointInvariant is returned when SQLite reports more
	// checkpointed pages than the WAL contains. It is not retryable.
	ErrDatabaseCheckpointInvariant = &CheckpointInvariantError{msg: "database checkpoint invariant violation"}
)

// CheckpointManager manages checkpointing of the database across checkpoints.
//
// A key goal of the CheckpointManager is to ensure that a checkpoint attempt
// is not excessively blocked by a concurrent read. If a read is blocking a
// checkpoint the manager manages its state so that a failed checkpoint is
// handled gracefully by the next checkpoint attempt.
//
// The CheckpointManager is not safe for concurrent use, and not safe for use
// with concurrent writes to the database. It is the caller's responsibility
// to ensure that checkpoint attempts are serialized and not concurrent with
// writes to the database.
type CheckpointManager struct {
	db      *DB
	dbPath  string
	walPath string

	// resetWatch carries forward state from a partial-checkpoint (all pages
	// moved but WAL not truncated) so the next attempt can detect whether
	// SQLite reset the WAL in the meantime and decide where to resume.
	resetWatch *WALResetWatch

	logger *log.Logger
}

// NewCheckpointManager returns a new CheckpointManager for the given database.
func NewCheckpointManager(db *DB) (*CheckpointManager, error) {
	return &CheckpointManager{
		db:         db,
		dbPath:     db.Path(),
		resetWatch: &WALResetWatch{},
		walPath:    db.WALPath(),
		logger:     log.New(log.Writer(), "[db-checkpoint] ", log.LstdFlags),
	}, nil
}

// CheckpointManagerMeta contains metadata about a checkpoint attempt made
// through CheckpointManager. It embeds CheckpointMeta (the DB-level result)
// and adds fields the manager itself observes.
type CheckpointManagerMeta struct {
	CheckpointMeta

	// WALReset is true if, on entry to this attempt, the manager detected
	// that the WAL had been reset since the previous attempt (salt mismatch
	// with the saved value). It is only meaningful when the manager was
	// tracking partial-checkpoint state from a prior call (i.e. the prior
	// call left nextFrameIdx > 0); otherwise it is always false.
	WALReset bool
}

// String returns a string representation of the CheckpointManagerMeta.
func (m *CheckpointManagerMeta) String() string {
	return fmt.Sprintf("%s, WALReset=%t", &m.CheckpointMeta, m.WALReset)
}

// Checkpoint attempts to truncate the WAL, waiting up to timeout for readers.
//
// With a non-nil writer, Checkpoint also writes a compacted WAL and returns
// its size. The copy is usable if all frames were checkpointed, even if a
// reader prevented truncation. If the error wraps ErrFullSnapshotRequired,
// the caller must take a full snapshot before resuming incremental snapshots.
func (cm *CheckpointManager) Checkpoint(w io.Writer, timeout time.Duration) (*CheckpointManagerMeta, int64, error) {
	numCheckpointTotal.Add(1)

	walSzPre, err := fsutil.FileSize(cm.walPath)
	if err != nil {
		return nil, 0, fmt.Errorf("stat WAL file: %w", err)
	}
	preCompactWALSize.Set(walSzPre)

	if walSzPre == 0 {
		cm.resetWatch.Disarm()
		return &CheckpointManagerMeta{}, 0, nil
	}

	if w == nil {
		// Short-circuit if no writer is provided, just checkpoint and truncate the database.
		meta, err := cm.db.CheckpointWithTimeout(CheckpointTruncate, timeout)
		if err != nil {
			return nil, 0, err
		}
		mmeta := &CheckpointManagerMeta{CheckpointMeta: *meta}
		if !meta.Success() {
			return mmeta, 0, fmt.Errorf("checkpoint did not complete within %s", timeout)
		}
		cm.resetWatch.Disarm()
		return mmeta, 0, nil
	}

	/////////////////////////////////////////////////////////////////////////////////
	// Write the compacted WAL pages to the provided writer.
	walFD, err := os.Open(cm.walPath)
	if err != nil {
		return nil, 0, err
	}
	defer walFD.Close()

	// Record the salt in the WAL header before any changes take place. If we
	// were watching for a WAL reset, the watch tells us where to resume and
	// whether the WAL was in fact reset since it was armed.
	preChkSalt, err := wal.ReadSaltAt(walFD)
	if err != nil {
		return nil, 0, fmt.Errorf("read WAL salt: %w", err)
	}
	startFrameIdx, walReset := cm.resetWatch.Check(preChkSalt)

	// PASSIVE copies pages into the database without changing the WAL bytes.
	// With writes suspended, compaction can read those bytes concurrently.
	passiveDone := make(chan error, 1)
	go func() {
		_, err := cm.db.CheckpointWithTimeout(CheckpointPassive, 0)
		passiveDone <- err
	}()

	n, compactErr := writeCompactedWAL(w, io.NewSectionReader(walFD, 0, walSzPre), startFrameIdx)
	// Join even on failure, before writes can resume. If PASSIVE moved every
	// frame, the next write can reset the WAL even without a TRUNCATE.
	if err := errors.Join(compactErr, <-passiveDone); err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrFullSnapshotRequired, err)
	}

	/////////////////////////////////////////////////////////////////////////////////
	// Now, attempt to perform a TRUNCATE checkpoint of the database. Close the WAL
	// file handle explicitly to avoid any chance of interfering with SQLite.
	if err := walFD.Close(); err != nil {
		return nil, 0, fmt.Errorf("%w: close WAL file: %w", ErrFullSnapshotRequired, err)
	}
	meta, err := cm.db.CheckpointWithTimeout(CheckpointTruncate, timeout)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: truncate checkpoint: %w", ErrFullSnapshotRequired, err)
	}
	mmeta := &CheckpointManagerMeta{
		CheckpointMeta: *meta,
		WALReset:       walReset,
	}

	rc, pnLog, pnCkpt := meta.Code, meta.Pages, meta.Moved
	// SQLite reports negative counts when it could not inspect the WAL.
	// Equal counts in that case do not establish that all frames were moved.
	if pnLog < 0 || pnCkpt < 0 {
		return mmeta, 0, fmt.Errorf("%w: unavailable checkpoint counts: %s", ErrFullSnapshotRequired, meta)
	}
	if rc == 0 {
		// WAL was reset. Next write will start at the beginning of the WAL file.
		numCheckpointWALTruncated.Add(1)
		cm.resetWatch.Disarm()
		return mmeta, n, nil
	}
	if pnCkpt < pnLog {
		// In this case future writes to the WAL will be appended, so just treat
		// this checkpoint as failed; nothing about our state needs to be updated.
		// Next time we will retry the checkpoint from the same offset and attempt
		// to move all pages.
		numCheckpointBusyErrors.Add(1)
		return mmeta, 0, ErrDatabaseCheckpointBusy
	} else if pnCkpt == pnLog {
		// In this case, the checkpoint failed, all pages were moved, but the WAL
		// file was not truncated. We can use the WAL data, but it requires special
		// handling.
		//
		// We do not know where the next WAL frame will be written. That is only
		// revealed when the next write takes place: SQLite might append at the end
		// of the WAL file, or it might reset the WAL and write from the start. The
		// only way to tell on the next checkpoint attempt is to compare salt
		// values, so arm the watch with the salt and resume frame we will need.
		numCheckpointPartial.Add(1)
		cm.resetWatch.Arm(preChkSalt, int64(pnCkpt))
		return mmeta, n, nil
	}
	numCheckpointInvariantErrors.Add(1)
	return mmeta, 0, ErrDatabaseCheckpointInvariant
}

// writeCompactedWAL writes the latest committed version of each page from
// startFrameIdx onward. The reader must include the original WAL header.
func writeCompactedWAL(w io.Writer, r *io.SectionReader, startFrameIdx int64) (int64, error) {
	start := time.Now()
	scanner, err := wal.NewCompactingFrameScanner(r, startFrameIdx, false)
	if err != nil {
		return 0, fmt.Errorf("create compacting frame scanner: %w", err)
	}
	ww, err := wal.NewWriter(scanner)
	if err != nil {
		return 0, fmt.Errorf("create WAL writer: %w", err)
	}
	// Batch frame headers and page data, capping the buffer at the
	// source WAL size for small snapshots.
	bw := bufio.NewWriterSize(w, int(min(r.Size(), 128*1024)))
	n, err := ww.WriteTo(bw)
	if err != nil {
		return 0, fmt.Errorf("write WAL data: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return 0, fmt.Errorf("flush WAL data: %w", err)
	}
	createCompactedWALDuration.Since(start)
	compactedWALSize.Set(n)
	return n, nil
}

// Close closes the CheckpointManager.
func (cm *CheckpointManager) Close() error {
	return nil
}
