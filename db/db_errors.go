package db

import (
	"errors"

	"github.com/rqlite/go-sqlite3"
	command "github.com/rqlite/rqlite/v10/command/proto"
)

// SQLiteError is a representation of the SQLite-level detailed error.
type SQLiteError struct {
	Code         int32
	ExtendedCode int32
	SystemErrno  int32
}

// ReadOnlyError returns true if the error is a read-only error.
func (e *SQLiteError) ReadOnlyError() bool {
	return e.Code == int32(sqlite3.ErrReadonly)
}

// NewSQLiteErrorFromError extracts a full structured SQLite error from an error,
// returning nil if the error is not a SQLite error.
func NewSQLiteErrorFromError(err error) *SQLiteError {
	var sqErr sqlite3.Error
	if errors.As(err, &sqErr) {
		return &SQLiteError{
			Code:         int32(sqErr.Code),
			ExtendedCode: int32(sqErr.ExtendedCode),
			SystemErrno:  int32(sqErr.SystemErrno),
		}
	}
	return nil
}

// newErrorProto returns the structured form of err. The message is always
// set. The SQLite result codes are present only when err wraps a SQLite
// error; timeouts, parameter conversion failures, and other non-SQLite errors
// carry no codes.
func newErrorProto(err error) *command.Error {
	e := &command.Error{
		Message: err.Error(),
	}
	if se := NewSQLiteErrorFromError(err); se != nil {
		e.Sqlite = &command.SQLiteErrorCodes{
			Code:         se.Code,
			ExtendedCode: se.ExtendedCode,
			SystemErrno:  se.SystemErrno,
		}
	}
	return e
}

// newExecuteResultError returns an ExecuteResult describing err, carrying
// both the legacy error message and the structured error.
func newExecuteResultError(err error) *command.ExecuteResult {
	return &command.ExecuteResult{
		Error:   err.Error(),
		ErrorV2: newErrorProto(err),
	}
}

// newQueryRowsError returns a QueryRows describing err, carrying both the
// legacy error message and the structured error.
func newQueryRowsError(err error) *command.QueryRows {
	rows := &command.QueryRows{}
	setQueryRowsError(rows, err)
	return rows
}

// setQueryRowsError records err on an existing QueryRows, carrying both the
// legacy error message and the structured error.
func setQueryRowsError(rows *command.QueryRows, err error) {
	rows.Error = err.Error()
	rows.ErrorV2 = newErrorProto(err)
}

// FatalError indicates that a database operation failed for a reason which may
// differ between replicas. Callers applying replicated commands must stop normal
// operation and recover from a known-good state rather than skip the command.
// The DB package reports this condition but does not terminate the process.
type FatalError struct {
	err error
}

func (e *FatalError) Error() string { return e.err.Error() }

// Unwrap returns the original error, including any SQLite error details.
func (e *FatalError) Unwrap() error { return e.err }

// nodeLocalErrorCodes lists primary codes treated as fatal unless classifyError
// recognizes a deterministic failure by its extended code.
// Busy and locked errors are fatal on write paths once they escape SQLite's
// busy handling. The read-only Query API retains ordinary error handling.
// Interrupts and context cancellation retain their existing, separate policy.
var nodeLocalErrorCodes = map[sqlite3.ErrNo]struct{}{
	sqlite3.ErrFull:     {}, // Storage capacity exhausted.
	sqlite3.ErrIoErr:    {}, // Filesystem or device failure.
	sqlite3.ErrNomem:    {}, // Memory allocation failure.
	sqlite3.ErrCorrupt:  {}, // Database corruption.
	sqlite3.ErrNotADB:   {}, // Invalid database file.
	sqlite3.ErrCantOpen: {}, // Database or temporary file cannot be opened.
	sqlite3.ErrPerm:     {}, // Filesystem access denied.
	sqlite3.ErrReadonly: {}, // Required write access unavailable.
	sqlite3.ErrNoLFS:    {}, // Required filesystem capability unavailable.
	sqlite3.ErrProtocol: {}, // Locking protocol failure.
	sqlite3.ErrBusy:     {}, // Contention with another connection.
	sqlite3.ErrLocked:   {}, // Connection or shared-cache contention.
	sqlite3.ErrInternal: {}, // Engine malfunction.
	sqlite3.ErrMisuse:   {}, // Invalid engine usage.
}

// classifyError preserves ordinary errors and wraps node-local SQLite failures.
func classifyError(err error) error {
	if err == nil || isFatalError(err) {
		return err
	}
	var sqliteErr sqlite3.Error
	if errors.As(err, &sqliteErr) {
		// AUTOINCREMENT exhaustion depends only on the replicated table state.
		if sqliteErr.Code == sqlite3.ErrFull && sqliteErr.ExtendedCode == sqlite3.ErrFullAutoincrement {
			return err
		}
		if _, ok := nodeLocalErrorCodes[sqliteErr.Code]; ok {
			return &FatalError{err: err}
		}
	}
	return err
}

func isFatalError(err error) bool {
	var fatal *FatalError
	return errors.As(err, &fatal)
}

// preserveFatalError promotes fatal cleanup failures without replacing an
// earlier fatal error. Nonfatal cleanup errors retain their existing behavior.
func preserveFatalError(err *error, cleanupErr error) {
	*err = classifyError(*err)
	if cleanupErr = classifyError(cleanupErr); isFatalError(cleanupErr) && !isFatalError(*err) {
		*err = cleanupErr
	}
}
