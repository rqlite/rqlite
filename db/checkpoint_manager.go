package db

import (
	"bufio"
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

	// Timings belong to this attempt, independent of other database activity.
	Timings CheckpointTimings

	// WALReset is true if, on entry to this attempt, the manager detected
	// that the WAL had been reset since the previous attempt (salt mismatch
	// with the saved value). It is only meaningful when the manager was
	// tracking partial-checkpoint state from a prior call (i.e. the prior
	// call left nextFrameIdx > 0); otherwise it is always false.
	WALReset bool
}

// CheckpointTimings records the work done by one checkpoint. Compact includes
// Scan, Write and Flush. Truncate includes connection setup and cleanup.
// Stages skipped by this checkpoint have zero duration.
type CheckpointTimings struct {
	Compact, Scan, Write, Flush time.Duration
	Truncate                    time.Duration
}

// String returns a string representation of the CheckpointManagerMeta.
func (m *CheckpointManagerMeta) String() string {
	return fmt.Sprintf("%s, WALReset=%t", &m.CheckpointMeta, m.WALReset)
}

// Checkpoint performs a checkpoint(TRUNCATE) of the database.
//
// If w is non-nil Checkpoint writes a compacted copy of the WAL to the given writer
// before performing the checkpoint, and returns the number of bytes written whenever
// it returns no error. The checkpoint operation will block for at most the given
// timeout duration. If the checkpoint operation fails to complete within the
// timeout, an error is returned.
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
		start := time.Now()
		meta, err := cm.db.CheckpointWithTimeout(CheckpointTruncate, timeout)
		if err != nil {
			return nil, 0, err
		}
		mmeta := &CheckpointManagerMeta{CheckpointMeta: *meta, Timings: CheckpointTimings{Truncate: time.Since(start)}}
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

	compactStartTime := time.Now()
	var timings CheckpointTimings
	// Keep the scanner's seeks in memory. The section starts at the WAL
	// header even when compaction resumes partway through the file.
	walReader := io.NewSectionReader(walFD, 0, walSzPre)
	scanner, err := wal.NewCompactingFrameScanner(walReader, startFrameIdx, false)
	if err != nil {
		return nil, 0, fmt.Errorf("create compacting frame scanner: %w", err)
	}
	writeStart := time.Now()
	timings.Scan = writeStart.Sub(compactStartTime)
	ww, err := wal.NewWriter(scanner)
	if err != nil {
		return nil, 0, fmt.Errorf("create WAL writer: %w", err)
	}
	// Batch frame headers and page data, capping the buffer at the
	// source WAL size for small snapshots.
	bw := bufio.NewWriterSize(w, int(min(walSzPre, 128*1024)))
	n, err := ww.WriteTo(bw)
	if err != nil {
		return nil, 0, fmt.Errorf("write WAL data: %w", err)
	}
	// A failed flush must leave the live WAL intact for the next attempt.
	flushStart := time.Now()
	timings.Write = flushStart.Sub(writeStart)
	if err := bw.Flush(); err != nil {
		return nil, 0, fmt.Errorf("flush WAL data: %w", err)
	}
	compactEnd := time.Now()
	timings.Flush = compactEnd.Sub(flushStart)
	timings.Compact = compactEnd.Sub(compactStartTime)
	createCompactedWALDuration.Set(timings.Compact)
	compactedWALSize.Set(n)

	/////////////////////////////////////////////////////////////////////////////////
	// Now, attempt to perform a TRUNCATE checkpoint of the database. Close the WAL
	// file handle explicitly to avoid any chance of interfering with SQLite.
	if err := walFD.Close(); err != nil {
		return nil, 0, fmt.Errorf("close WAL file: %w", err)
	}
	truncateStart := time.Now()
	meta, err := cm.db.CheckpointWithTimeout(CheckpointTruncate, timeout)
	timings.Truncate = time.Since(truncateStart)
	if err != nil {
		return nil, 0, fmt.Errorf("checkpoint: %w", err)
	}
	mmeta := &CheckpointManagerMeta{
		CheckpointMeta: *meta,
		Timings:        timings,
		WALReset:       walReset,
	}

	rc, pnLog, pnCkpt := meta.Code, meta.Pages, meta.Moved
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

// Close closes the CheckpointManager.
func (cm *CheckpointManager) Close() error {
	return nil
}
