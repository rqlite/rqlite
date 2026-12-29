package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/go-sqlite3"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// Test_OpenNonExistentDatabase tests that opening a nonexistent database
// works OK. It should.
func Test_OpenNonExistentDatabase(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, false)
	if err != nil {
		t.Fatalf("error opening nonexistent database: %s", err.Error())
	}
	defer db.Close()
	// Confirm a file was created.
	if !fsutil.FileExists(path) {
		t.Fatalf("database file not created at %s", path)
	}
}

// Test_Open_WriterClock tests that the write connection of a database is
// opened with a clock of its own, which is not seen by its read connections
// or by any other database, and that the clock is removed when the database
// is closed.
func Test_Open_WriterClock(t *testing.T) {
	db, err := Open(mustTempPath(t), false, true)
	if err != nil {
		t.Fatalf("error opening database: %s", err.Error())
	}
	defer db.Close()
	other, err := Open(mustTempPath(t), false, true)
	if err != nil {
		t.Fatalf("error opening other database: %s", err.Error())
	}
	defer other.Close()

	ctx := context.Background()
	now := func(acquire func(context.Context) (*Conn, error)) string {
		t.Helper()
		conn, err := acquire(ctx)
		if err != nil {
			t.Fatalf("failed to acquire connection: %s", err.Error())
		}
		defer conn.Close()
		var s string
		if err := conn.conn.QueryRowContext(ctx, "SELECT datetime('now')").Scan(&s); err != nil {
			t.Fatalf("failed to query current time: %s", err.Error())
		}
		return s
	}

	const pinned = "2001-09-09 01:46:40"
	db.writer.clock.Pin(time.Date(2001, 9, 9, 1, 46, 40, 0, time.UTC))
	if got := now(db.AcquireWriter); got != pinned {
		t.Fatalf("write connection does not see the pinned time, got %s", got)
	}
	if got := now(db.AcquireReader); got == pinned {
		t.Fatalf("read connection sees the pinned time")
	}
	if got := now(other.AcquireWriter); got == pinned {
		t.Fatalf("write connection of another database sees the pinned time")
	}
	db.writer.clock.Unpin()
	if got := now(db.AcquireWriter); got == pinned {
		t.Fatalf("write connection still sees the pinned time after unpin")
	}

	// Once the database is closed, its clock must be gone. If it is, the name
	// it was registered under can be registered again.
	name := db.writer.clock.Name()
	if err := db.Close(); err != nil {
		t.Fatalf("failed to close database: %s", err.Error())
	}
	clock, err := sqlite3.RegisterClockVFS(name)
	if err != nil {
		t.Fatalf("clock still registered after database closed: %s", err.Error())
	}
	if err := clock.Unregister(); err != nil {
		t.Fatalf("failed to unregister clock: %s", err.Error())
	}
}

func Test_OpenEmptyInDELETEMode(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, false)
	if err != nil {
		t.Fatalf("error opening database")
	}
	defer db.Close()
	if db.WALEnabled() {
		t.Fatalf("WAL mode enabled")
	}
}

func Test_OpenEmptyInWALMode(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening database")
	}
	defer db.Close()
	if !db.WALEnabled() {
		t.Fatalf("WAL mode enabled")
	}

	// Ensure the -wal and -shm files are created.
	if !fsutil.FileExists(db.WALPath()) {
		t.Fatalf("WAL file not created at %s", db.WALPath())
	}
	if !fsutil.FileExists(db.Path() + "-shm") {
		t.Fatalf("WAL shm file not created at %s", db.WALPath()+"-shm")
	}
}

func Test_WALNotRemovedOnClose(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening nonexistent database")
	}
	defer db.Close()
	if !db.WALEnabled() {
		t.Fatalf("WAL mode not enabled")
	}

	_, err = db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	walPath := db.WALPath()
	if !fsutil.FileExists(walPath) {
		t.Fatalf("WAL file does not exist after creating a table")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("error closing database: %s", err.Error())
	}

	if !fsutil.FileExists(db.WALPath()) {
		t.Fatalf("WAL file removed after closing the database")
	}
}

// Test_WALNotChangedOnReopen tests that when a database with an existing
// file is opened, that the files are not modified in any way.
func Test_WALNotChangedOnReopen(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening nonexistent database")
	}
	defer db.Close()
	if !db.WALEnabled() {
		t.Fatalf("WAL mode not enabled")
	}

	_, err = db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	walPath := db.WALPath()
	if !fsutil.FileExists(walPath) {
		t.Fatalf("WAL file does not exist after creating a table")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("error closing database: %s", err.Error())
	}

	if !fsutil.FileExists(db.WALPath()) {
		t.Fatalf("WAL file removed after closing the database")
	}

	mainBytes := mustReadBytes(path)
	walBytes := mustReadBytes(walPath)

	// Reopen the database, and check the existing files are not modified.
	dbR, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening database post WAL deletion")
	}
	defer dbR.Close()
	if !bytes.Equal(mainBytes, mustReadBytes(path)) {
		t.Fatalf("database file changed after reopening")
	}
	if !bytes.Equal(walBytes, mustReadBytes(walPath)) {
		t.Fatalf("WAL file changed after reopening")
	}
}

// Test_WALNotCheckpointedOnClose tests that a) the database isn't checkpointed
// on close, and that removing the WAL file doesn't affect the main database --
// and that it can be opened. This is about testing that we can handle a hard
// crash, where WAL files are left behind and we want to discard them.
func Test_WALNotCheckpointedOnClose(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening nonexistent database")
	}
	defer db.Close()
	if !db.WALEnabled() {
		t.Fatalf("WAL mode not enabled")
	}

	_, err = db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	walPath := db.WALPath()
	if !fsutil.FileExists(walPath) {
		t.Fatalf("WAL file does not exist after creating a table")
	}

	// Checkpoint so the table exists in the main database file.
	if _, err := db.Checkpoint(CheckpointTruncate); err != nil {
		t.Fatalf("failed to checkpoint database: %s", err.Error())
	}

	// Now, insert a record to bring back a non-zero-length WAL.
	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	if mustFileSize(walPath) == 0 {
		t.Fatalf("WAL file size is zero after insertion")
	}

	// Ensure that the main SQLite file is not changed at close-time.
	bytesPre := mustReadBytes(path)
	if err := db.Close(); err != nil {
		t.Fatalf("error closing database: %s", err.Error())
	}
	bytesPost := mustReadBytes(path)
	if !bytes.Equal(bytesPre, bytesPost) {
		t.Fatalf("database changed after closing")
	}

	if !fsutil.FileExists(db.WALPath()) {
		t.Fatalf("WAL file removed after closing the database")
	}

	// Remove the WAL file, and confirm we now have an empty table in
	// the database.
	if err := fsutil.Remove(walPath); err != nil {
		t.Fatalf("failed to remove WAL file: %s", err.Error())
	}

	db, err = Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening database post WAL deletion")
	}
	defer db.Close()

	// Query the count in the table, should be zero.
	q, err := db.QueryStringStmt("SELECT COUNT(*) FROM foo")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Finally, run an integrity check on the database.
	res, err := db.VerifyIntegrity()
	if err != nil {
		t.Fatalf("failed to run integrity check on database: %s", err.Error())
	}
	if !res.OK {
		t.Fatalf("integrity check failed: %v", res.Issues)
	}
}

func Test_RemoveFiles(t *testing.T) {
	d := t.TempDir()
	mustCreateClosedFile(fmt.Sprintf("%s/foo", d))
	mustCreateClosedFile(fmt.Sprintf("%s/foo-wal", d))

	if err := RemoveFiles(fmt.Sprintf("%s/foo", d)); err != nil {
		t.Fatalf("failed to remove files: %s", err.Error())
	}

	files, err := os.ReadDir(d)
	if err != nil {
		t.Fatalf("failed to read directory: %s", err.Error())
	}
	if len(files) != 0 {
		t.Fatalf("expected directory to be empty, but wasn't")
	}
}

func Test_DBPaths(t *testing.T) {
	dbWAL, pathWAL := mustCreateOnDiskDatabaseWAL(t)
	defer dbWAL.Close()
	if exp, got := pathWAL, dbWAL.Path(); exp != got {
		t.Fatalf("expected path %s, got %s", exp, got)
	}
	if exp, got := pathWAL+"-wal", dbWAL.WALPath(); exp != got {
		t.Fatalf("expected WAL path %s, got %s", exp, got)
	}
	if p1, p2 := WALPath(pathWAL), dbWAL.WALPath(); p1 != p2 {
		t.Fatalf("WAL paths are not equal (%s != %s)", p1, p2)
	}

	db, path := mustCreateOnDiskDatabase(t)
	defer db.Close()
	if exp, got := path, db.Path(); exp != got {
		t.Fatalf("expected path %s, got %s", exp, got)
	}
	if exp, got := "", db.WALPath(); exp != got {
		t.Fatalf("expected WAL path %s, got %s", exp, got)
	}
}

// Test_WALDatabaseCreatedOK tests that a WAL file is created, and that
// a checkpoint succeeds.
func Test_WALDatabaseCreatedOK(t *testing.T) {
	path := mustTempFile(t)

	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("failed to open database in WAL mode: %s", err.Error())
	}
	defer db.Close()

	if !db.WALEnabled() {
		t.Fatalf("WAL mode not enabled")
	}

	if _, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	w, err := IsWALModeEnabledSQLiteFile(path)
	if err != nil {
		t.Fatalf("failed to check WAL mode: %s", err.Error())
	}
	if !w {
		t.Fatalf("SQLite file not marked as WAL")
	}

	walPath := path + "-wal"
	if _, err := os.Stat(walPath); os.IsNotExist(err) {
		t.Fatalf("WAL file does not exist")
	}
	if mustFileSize(walPath) == 0 {
		t.Fatalf("WAL file exists but is empty")
	}

	if _, err := db.Checkpoint(CheckpointTruncate); err != nil {
		t.Fatalf("failed to checkpoint database in WAL mode: %s", err.Error())
	}
	if mustFileSize(walPath) != 0 {
		t.Fatalf("WAL file exists but is non-empty")
	}
	// Checkpoint a second time, to ensure it's idempotent.
	if _, err := db.Checkpoint(CheckpointTruncate); err != nil {
		t.Fatalf("failed to checkpoint database in WAL mode: %s", err.Error())
	}
}

// Test_WALDatabaseCreatedOKFromDELETE tests that a WAL database is created properly,
// even when supplied with a DELETE-mode database.
func Test_WALDatabaseCreatedOKFromDELETE(t *testing.T) {
	deletePath := mustTempFile(t)
	deleteDB, err := Open(deletePath, false, false)
	if err != nil {
		t.Fatalf("failed to open database in WAL mode: %s", err.Error())
	}
	defer deleteDB.Close()
	if _, err := deleteDB.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = deleteDB.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}

	walDB, err := Open(deletePath, false, true)
	if err != nil {
		t.Fatalf("failed to open database in WAL mode: %s", err.Error())
	}
	defer walDB.Close()
	w, err := IsWALModeEnabledSQLiteFile(deletePath)
	if err != nil {
		t.Fatalf("failed to check WAL mode: %s", err.Error())
	}
	if !w {
		t.Fatalf("SQLite file not marked as WAL")
	}
	rows, err := walDB.QueryStringStmt("SELECT * FROM foo")
	if err != nil {
		t.Fatalf("failed to query WAL table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

// Test_DELETEDatabaseCreatedOKFromWAL tests that a DELETE database is created properly,
// even when supplied with a WAL-mode database.
func Test_DELETEDatabaseCreatedOKFromWAL(t *testing.T) {
	walPath := mustTempFile(t)
	walDB, err := Open(walPath, false, true)
	if err != nil {
		t.Fatalf("failed to open database in WAL mode: %s", err.Error())
	}
	defer walDB.Close()
	if _, err := walDB.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = walDB.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	if err := walDB.Close(); err != nil {
		// Closing the WAL database is required if it's to be opened in DELETE mode.
		t.Fatalf("failed to close database: %s", err.Error())
	}

	deleteDB, err2 := Open(walPath, false, false)
	if err2 != nil {
		t.Fatalf("failed to open database in DELETE mode: %s", err2.Error())
	}
	defer deleteDB.Close()
	d, err := IsDELETEModeEnabledSQLiteFile(walPath)
	if err != nil {
		t.Fatalf("Failed to check DELETE mode: %s", err.Error())
	}
	if !d {
		t.Fatalf("SQLite file not marked as DELETE")
	}
	rows, err := deleteDB.QueryStringStmt("SELECT * FROM foo")
	if err != nil {
		t.Fatalf("failed to query WAL table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

func test_FileCreationOnDisk(t *testing.T, db *DB) {
	defer db.Close()
	if db.FKEnabled() {
		t.Fatal("FK constraints marked as enabled")
	}

	// Confirm checkpoint works on all types of on-disk databases. Worst case, this
	// should be ignored.
	if _, err := db.Checkpoint(CheckpointRestart); err != nil {
		t.Fatalf("failed to checkpoint database in DELETE mode: %s", err.Error())
	}
}

// test_ConnectionIsolationOnDisk tests that ISOLATION behavior of on-disk databases doesn't
// change unexpectedly.
func test_ConnectionIsolationOnDisk(t *testing.T, db *DB) {
	r, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = db.ExecuteStringStmt("BEGIN")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for execute, expected %s, got %s", exp, got)
	}

	q, err := db.QueryStringStmt("SELECT * FROM foo")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	_, err = db.ExecuteStringStmt("COMMIT")
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}

	q, err = db.QueryStringStmt("SELECT * FROM foo")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

func Test_DatabaseCommonOnDiskOperations(t *testing.T) {
	testCases := []struct {
		name     string
		testFunc func(*testing.T, *DB)
	}{
		{"FileCreationOnDisk", test_FileCreationOnDisk},
		{"ConnectionIsolationOnDisk", test_ConnectionIsolationOnDisk},
	}

	for _, tc := range testCases {
		db, _ := mustCreateOnDiskDatabase(t)
		defer db.Close()
		t.Run(tc.name+":disk", func(t *testing.T) {
			tc.testFunc(t, db)
		})

		db, _ = mustCreateOnDiskDatabaseWAL(t)
		defer db.Close()
		t.Run(tc.name+":wal", func(t *testing.T) {
			tc.testFunc(t, db)
		})
	}
}

func Test_SetMaxReadOnlyConns(t *testing.T) {
	path := mustTempPath(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("error opening nonexistent database")
	}
	defer db.Close()

	db.SetMaxReadOnlyConns(42)
	stats := db.readers.poolStats()
	if got, exp := stats.MaxOpenConnections, 42; got != exp {
		t.Fatalf("incorrect max readonly conns, exp %d, got %d", exp, got)
	}
}

func Test_DBSums(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	getSums := func() (string, string) {
		sumDB, err := db.DBSum()
		if err != nil {
			t.Fatalf("failed to get DB checksum: %s", err.Error())
		}
		sumWAL, err := db.WALSum()
		if err != nil {
			t.Fatalf("failed to get WAL checksum: %s", err.Error())
		}
		return sumDB, sumWAL
	}

	r, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	sumDBPre, sumWALPre := getSums()
	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	sumDBPost, sumWALPost := getSums()
	if sumDBPost != sumDBPre {
		t.Fatalf("DB sum changed after insertion")
	}
	if sumWALPost == sumWALPre {
		t.Fatalf("WAL sum did not change after insertion")
	}

	if _, err := db.Checkpoint(CheckpointRestart); err != nil {
		t.Fatalf("failed to checkpoint database: %s", err.Error())
	}

	sumDBPostChk, _ := getSums()
	if sumDBPostChk == sumDBPost {
		t.Fatalf("DB sum did not change after checkpoint")
	}
}

func Test_DBLastModified(t *testing.T) {
	path := mustTempFile(t)
	db, err := Open(path, false, true)
	if err != nil {
		t.Fatalf("failed to open database in WAL mode: %s", err.Error())
	}
	defer db.Close()

	lm, err := db.LastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if lm.IsZero() {
		t.Fatalf("last modified time is zero")
	}
	lmDB, err := db.DBLastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if lmDB.IsZero() {
		t.Fatalf("last modified time is zero")
	}

	// Write some data, check times are later.
	_, err = db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	lm2, err := db.LastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if lm2.Before(lm) {
		t.Fatalf("last modified time not updated")
	}
	lmDB2, err := db.DBLastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if !lmDB2.Equal(lmDB) {
		t.Fatalf("last modified time changed for DB even though only WAL should have changed")
	}

	// Checkpoint, and check time is later. On some platforms the time resolution isn't that
	// high, so we sleep so the test won't suffer a false failure.
	time.Sleep(1 * time.Second)
	if _, err := db.Checkpoint(CheckpointRestart); err != nil {
		t.Fatalf("failed to checkpoint database: %s", err.Error())
	}
	lm3, err := db.LastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if lm3.Before(lm2) {
		t.Fatalf("last modified time not updated after checkpoint")
	}
	lmDB3, err := db.DBLastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if !lmDB3.After(lmDB2) {
		t.Fatalf("last modified time not updated for DB after checkpoint")
	}

	// Call again, without changes, check time is same.
	lm4, err := db.LastModified()
	if err != nil {
		t.Fatalf("failed to get last modified time: %s", err.Error())
	}
	if !lm4.Equal(lm3) {
		t.Fatalf("last modified time updated without changes")
	}
}

// Test_DBStats_NoPragmaConnectionLeak verifies that calling Stats() does not
// leave any additional connections open on the rw pool after it returns.
// Previously, pragmas() acquired a separate connection per pragma rather than
// batching them on a single connection, and txStatus() deferred Close() inside
// a loop, keeping all connections alive until the function returned.
func Test_DBStats_NoPragmaConnectionLeak(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	// Baseline: how many connections are in use before Stats() is called.
	beforeRW := db.writer.poolStats().InUse

	stats, err := db.Stats()
	if err != nil {
		t.Fatalf("Stats() returned error: %s", err)
	}
	if stats == nil {
		t.Fatal("Stats() returned nil")
	}

	// After Stats() returns every transient connection must have been released.
	afterRW := db.writer.poolStats().InUse
	if afterRW != beforeRW {
		t.Fatalf("expected %d rw connections in use after Stats(), got %d", beforeRW, afterRW)
	}
}

// Test_DBStats_PragmaFields verifies that the pragmas map returned by Stats()
// contains the expected keys for both the rw and ro pools.
func Test_DBStats_PragmaFields(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	stats, err := db.Stats()
	if err != nil {
		t.Fatalf("Stats() returned error: %s", err)
	}

	pragmas, ok := stats["pragmas"].(map[string]any)
	if !ok {
		t.Fatalf("expected pragmas map, got %T", stats["pragmas"])
	}

	for _, pool := range []string{"rw", "ro"} {
		poolPragmas, ok := pragmas[pool].(map[string]string)
		if !ok {
			t.Fatalf("expected pragmas[%q] to be map[string]string, got %T", pool, pragmas[pool])
		}
		if _, ok := poolPragmas["busy_timeout"]; ok != (pool == "rw") {
			t.Errorf("busy_timeout should only be reported for the writer, got %v", pragmas)
		}
		for _, key := range []string{"synchronous", "journal_mode", "foreign_keys", "wal_autocheckpoint"} {
			if _, exists := poolPragmas[key]; !exists {
				t.Errorf("pragmas[%q] missing key %q", pool, key)
			}
		}
	}
}

func Test_DB_BusyTimeout(t *testing.T) {
	// The driver default applies when no busy timeout is configured.
	db, path := mustCreateOnDiskDatabaseWAL(t)
	rw, ro, err := db.BusyTimeout()
	if err != nil {
		t.Fatalf("failed to get busy_timeout: %s", err.Error())
	}
	if rw != 5000 || ro != 5000 {
		t.Fatalf("want default busy_timeout rw=5000, ro=5000, got rw=%d, ro=%d", rw, ro)
	}
	db.Close()

	wantRw := 1 + rand.N(10000)
	wantRo := 1 + rand.N(10000)
	cfg := NewConfig(ConnConfig{}, true)
	cfg.Writer.BusyTimeout = time.Duration(wantRw) * time.Millisecond
	cfg.Readers.BusyTimeout = time.Duration(wantRo) * time.Millisecond
	db, err = OpenWithConfig(path, cfg)
	if err != nil {
		t.Fatalf("failed to open database: %s", err.Error())
	}
	defer db.Close()

	gotRwOnly, err := db.RWBusyTimeout()
	if err != nil {
		t.Fatalf("failed to get read-write busy_timeout: %s", err.Error())
	}
	if gotRwOnly != wantRw {
		t.Fatalf("want read-write busy_timeout=%d, got %d", wantRw, gotRwOnly)
	}

	gotRoOnly, err := db.ROBusyTimeout()
	if err != nil {
		t.Fatalf("failed to get read-only busy_timeout: %s", err.Error())
	}
	if gotRoOnly != wantRo {
		t.Fatalf("want read-only busy_timeout=%d, got %d", wantRo, gotRoOnly)
	}

	gotRw, gotRo, err := db.BusyTimeout()
	if err != nil {
		t.Fatalf("failed to get busy_timeout: %s", err.Error())
	}

	if gotRw != wantRw || gotRo != wantRo {
		t.Fatalf("want busy_timeout rw=%d, ro=%d, got rw=%d, ro=%d", wantRw, wantRo, gotRw, gotRo)
	}
}

// Test_DB_BusyTimeout_AllReaders tests that the read-only busy timeout reaches
// every reader connection, including ones opened after the database was.
func Test_DB_BusyTimeout_AllReaders(t *testing.T) {
	const wantRo = 5678
	cfg := NewConfig(ConnConfig{}, true)
	cfg.Readers.BusyTimeout = wantRo * time.Millisecond
	path := mustTempFile(t)
	db, err := OpenWithConfig(path, cfg)
	if err != nil {
		t.Fatalf("failed to open database: %s", err.Error())
	}
	defer db.Close()

	// Hold one reader so the second acquire must open a new connection.
	r1, err := db.AcquireReader(context.Background())
	if err != nil {
		t.Fatalf("failed to acquire first reader: %s", err.Error())
	}
	defer r1.Close()
	r2, err := db.AcquireReader(context.Background())
	if err != nil {
		t.Fatalf("failed to acquire second reader: %s", err.Error())
	}
	defer r2.Close()

	for i, r := range []*Conn{r1, r2} {
		got, err := r.BusyTimeout()
		if err != nil {
			t.Fatalf("failed to get busy_timeout on reader %d: %s", i+1, err.Error())
		}
		if got != wantRo {
			t.Fatalf("reader %d: want busy_timeout=%d, got %d", i+1, wantRo, got)
		}
	}
}

// Test_DB_CompileOptions tests that we can fetch the compile options, and that the
// underlying SQLite library is compiled as expected.
func Test_DB_CompileOptions(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	opts, err := db.CompileOptions()
	if err != nil {
		t.Fatalf("failed to retrieve compilation options: %s", err.Error())
	}

	for _, o := range []string{
		"DEFAULT_WAL_AUTOCHECKPOINT=0",
		"DEFAULT_SYNCHRONOUS=0",
		"DEFAULT_WAL_SYNCHRONOUS=0",
	} {
		if !slices.Contains(opts, o) {
			t.Fatalf("%s not present in compile options", o)
		}
	}
}

// Test_DB_CompileOptions_Concurrent tests that the compile options can be
// fetched by concurrent callers, as they are when the status of a node is
// requested more than once at a time.
func Test_DB_CompileOptions_Concurrent(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	// Make every caller read the options from the database.
	compileOptions = nil

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opts, err := db.CompileOptions()
			if err != nil {
				t.Errorf("failed to retrieve compilation options: %s", err.Error())
			} else if len(opts) == 0 {
				t.Error("no compile options returned")
			}
		}()
	}
	wg.Wait()
}

func Test_DB_SetSynchronousMode(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	modes := []SynchronousMode{
		SynchronousOff,
		SynchronousNormal,
		SynchronousFull,
		SynchronousExtra,
	}
	for _, m := range modes {
		if db.SetSynchronousMode(m) != nil {
			t.Fatalf("failed to set synchronous mode to %s", m)
		}
		mm, err := db.GetSynchronousMode()
		if err != nil {
			t.Fatalf("failed to get synchronous mode: %s", err.Error())
		}
		if mm != m {
			t.Fatalf("synchronous mode not set to %s", m)
		}
	}
}

func Test_DB_Size(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.Size(); err != nil {
		t.Fatalf("failed to read database size: %s", err)
	}
}

func Test_DB_FileSize(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.FileSize(); err != nil {
		t.Fatalf("failed to read database file size: %s", err)
	}
}

func Test_DB_WALSize(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.WALSize(); err != nil {
		t.Fatalf("failed to read database WAL file size: %s", err)
	}
}

func Test_DB_ColumnNames(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	names, err := db.ColumnNames("foo")
	if err == nil {
		t.Fatalf("expected error when getting column names for non-existent table")
	}

	_, err = db.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, "my ""quoted"" name" TEXT, age NUMERIC, height REAL, data BLOB)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	names, err = db.ColumnNames("; DROP TABLE foo")
	if err == nil {
		t.Fatalf("expected error when getting column names for an invalid table name")
	}

	names, err = db.ColumnNames("foo")
	if err != nil {
		t.Fatalf("failed to get column names: %s", err.Error())
	}

	expNames := []string{"id", `my "quoted" name`, "age", "height", "data"}
	if !slices.Equal(names, expNames) {
		t.Fatalf("unexpected column names, expected %v, got %v", expNames, names)
	}
}

func Test_DB_ColumnNames_QuotedTableName(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt(`CREATE TABLE "my ""q"" table" (id INTEGER NOT NULL PRIMARY KEY)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	names, err := db.ColumnNames(`my "q" table`)
	if err != nil {
		t.Fatalf("failed to get column names: %s", err.Error())
	}

	expNames := []string{"id"}
	if !slices.Equal(names, expNames) {
		t.Fatalf("unexpected column names, expected %v, got %v", expNames, names)
	}
}

func Test_DB_TableColumnTypes(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	types, err := db.TableColumnTypes("foo")
	if err == nil {
		t.Fatalf("expected error when getting column types for non-existent table")
	}

	_, err = db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT, age NUMERIC, height REAL, data BLOB)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	types, err = db.TableColumnTypes("; DROP TABLE foo")
	if err == nil {
		t.Fatalf("expected error when getting column types for non-existent table")
	}

	types, err = db.TableColumnTypes("foo")
	if err != nil {
		t.Fatalf("failed to get column types: %s", err.Error())
	}

	expTypes := map[string]string{
		"id":     "INTEGER",
		"name":   "TEXT",
		"age":    "NUMERIC",
		"height": "REAL",
		"data":   "BLOB",
	}
	if len(types) != len(expTypes) {
		t.Fatalf("unexpected number of column types, expected %d, got %d", len(expTypes), len(types))
	}
	for k, v := range expTypes {
		if types[k] != v {
			t.Fatalf("unexpected type for column %s, expected %s, got %s", k, v, types[k])
		}
	}
}

func Test_DB_TableColumnTypes_QuotedTableName(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.ExecuteStringStmt(`CREATE TABLE "my ""quoted"" table name" (id INTEGER NOT NULL PRIMARY KEY)`); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	types, err := db.TableColumnTypes(`my "quoted" table name`)
	if err != nil {
		t.Fatalf("failed to get column types: %s", err.Error())
	}

	expTypes := map[string]string{
		"id": "INTEGER",
	}
	if len(types) != len(expTypes) {
		t.Fatalf("unexpected number of column types, expected %d, got %d", len(expTypes), len(types))
	}
	for k, v := range expTypes {
		if types[k] != v {
			t.Fatalf("unexpected type for column %s, expected %s, got %s", k, v, types[k])
		}
	}
}

// Test_DB_AnalyzeStatements verifies that only nonempty batches start with
// the requested limit and that asking for recommendations leaves statistics unchanged.
func Test_DB_AnalyzeStatements(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	if _, err := db.AnalyzeStatements(-1); err == nil {
		t.Fatal("expected an error for a negative analysis limit")
	}

	const (
		foo    = `ANALYZE "main"."foo"`
		bar    = `ANALYZE "main"."bar"`
		quoted = `ANALYZE "main"."some.""quoted"" table"`
	)
	check := func(want ...string) []string {
		t.Helper()
		got, err := db.AnalyzeStatements(0)
		if err != nil {
			t.Fatal(err)
		}
		if len(want) > 0 {
			if len(got) == 0 || got[0] != "PRAGMA analysis_limit=0" {
				t.Fatalf("expected the analysis limit first, got %q", got)
			}
			got = got[1:]
			slices.Sort(got)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("got ANALYZE statements %q, want %q", got, want)
		}
		return got
	}
	check()
	mustExecute(db, `CREATE TABLE foo(x INTEGER UNIQUE)`)
	mustExecute(db, `INSERT INTO foo VALUES (1)`)

	// A dot, embedded quotes, and a space must survive as part of one identifier.
	mustExecute(db, `CREATE TABLE "some.""quoted"" table"(x TEXT UNIQUE)`)
	mustExecute(db, `INSERT INTO "some.""quoted"" table" VALUES ('a')`)
	stmts := check(foo, quoted)

	// Asking for recommendations must not create statistics.
	q := mustQuery(db, `SELECT name FROM sqlite_schema WHERE name='sqlite_stat1'`)
	if q[0].Error != "" || len(q[0].Values) != 0 {
		t.Fatalf("expected no sqlite_stat1 table, got %s", asJSON(q))
	}
	mustExecute(db, stmts[0])
	check(quoted)
	mustExecute(db, stmts[1])
	check()

	// A table that has grown substantially is eligible again, even if
	// no query on this connection has used its statistics.
	mustExecute(db, `WITH RECURSIVE n(i) AS (VALUES(2) UNION ALL SELECT i+1 FROM n WHERE i<100)
		INSERT INTO foo SELECT i FROM n`)
	check(foo)
	check(foo) // If the first call had run ANALYZE, foo would no longer be recommended.

	// Both the new table and the previously analyzed table should be recommended.
	mustExecute(db, `CREATE TABLE bar(x INTEGER UNIQUE)`)
	mustExecute(db, `INSERT INTO bar VALUES (1), (2), (3)`)
	mustExecute(db, `INSERT INTO foo VALUES (101), (102), (103)`)
	check(bar, foo)

	// ANALYZE "main" would analyze the entire database. SQLite qualifies the
	// table name so executing its recommendation leaves bar and foo alone.
	mustExecute(db, `CREATE TABLE "main"(x INTEGER UNIQUE)`)
	mustExecute(db, `INSERT INTO "main" VALUES (1)`)
	stmts = check(bar, foo, `ANALYZE "main"."main"`)
	mustExecute(db, stmts[2])
	check(bar, foo)
}

// Test_AnalyzeStatementValidation checks that only a single table-specific
// ANALYZE can be passed on to the Store.
func Test_AnalyzeStatementValidation(t *testing.T) {
	for _, stmt := range []string{
		`ANALYZE`,
		`ANALYZE "main"`,
		`ANALYZE "other"."foo"`,
		`ANALYZE "main"."foo"; ANALYZE "main"."bar"`,
		`ANALYZE "main"."foo"bar"`,
		`DROP TABLE "main"."foo"`,
	} {
		if analyzeStatementRE.MatchString(stmt) {
			t.Errorf("accepted unexpected statement %q", stmt)
		}
	}
}

func Test_DBOptimize(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	// Create the table, index, and write a bunch of records.
	r, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, first TEXT, last TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
	r, err = db.ExecuteStringStmt("CREATE INDEX idx_first ON foo(first)")
	if err != nil {
		t.Fatalf("failed to create index: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
	for range 100 {
		_, err = db.ExecuteStringStmt(`INSERT INTO foo(first) VALUES("alice")`)
		if err != nil {
			t.Fatalf("error executing insertion into table: %s", err.Error())
		}
	}
	q, err := db.QueryStringStmt("SELECT COUNT(*) FROM foo")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[100]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Stats shouldn't exist before an optimize.
	q, err = db.QueryStringStmt("SELECT * FROM sqlite_stat1")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"error":"no such table: sqlite_stat1","error_v2":{"message":"no such table: sqlite_stat1","sqlite":{"code":1,"extended_code":1}}}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Get file contents before an optimize.
	preDBBytes := mustReadBytes(db.Path())
	preWALBytes := mustReadBytes(db.WALPath())

	// Optimize and then confirm stats table is created.
	if err := db.Optimize(); err != nil {
		t.Fatalf("failed to optimize database: %s", err.Error())
	}
	q, err = db.QueryStringStmt("SELECT * FROM sqlite_stat1")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["tbl","idx","stat"],"types":["text","text","text"],"values":[["foo","idx_first","100 100"]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Confirm the database file is unchanged, but the WAL file is, i.e. that
	// stats are stored in the WAL like any other write operation.
	if !bytes.Equal(preDBBytes, mustReadBytes(db.Path())) {
		t.Fatalf("db file should be unchanged after optimize")
	}
	if bytes.Equal(preWALBytes, mustReadBytes(db.WALPath())) {
		t.Fatalf("wal file should be changed after optimize")
	}

	// Do another optimize since the function operates differently on subsequent calls.
	r, err = db.ExecuteStringStmt("CREATE INDEX idx_last ON foo(last)")
	if err != nil {
		t.Fatalf("failed to create index: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
	for range 100 {
		_, err = db.ExecuteStringStmt(`INSERT INTO foo(last) VALUES("bob")`)
		if err != nil {
			t.Fatalf("error executing insertion into table: %s", err.Error())
		}
	}
	q, err = db.QueryStringStmt("SELECT COUNT(*) FROM foo")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[200]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
	if err := db.Optimize(); err != nil {
		t.Fatalf("failed to optimize database: %s", err.Error())
	}
	q, err = db.QueryStringStmt("SELECT * FROM sqlite_stat1")
	if err != nil {
		t.Fatalf("failed to query empty table: %s", err.Error())
	}
	if exp, got := `[{"columns":["tbl","idx","stat"],"types":["text","text","text"],"values":[["foo","idx_last","200 100"],["foo","idx_first","200 100"]]}]`, asJSON(q); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

func Test_DB_Dump(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	const expRows = `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`

	if _, err := db.ExecuteStringStmt(`CREATE TABLE Album (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("load chinook: %v", err)
	}

	// verify original row count
	rows, err := db.QueryStringStmt("SELECT COUNT(*) FROM Album")
	if err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if got := asJSON(rows); got != expRows {
		t.Fatalf("original count: got %s want %s", got, expRows)
	}

	tests := []struct {
		name   string
		tables []string
		want   string
	}{
		{"full dump", nil, expRows},
		{"SQL injection", []string{"foo;DROP TABLE Album"}, `[{"error":"no such table: Album","error_v2":{"message":"no such table: Album","sqlite":{"code":1,"extended_code":1}}}]`},
		{"no such table", []string{"foo"}, `[{"error":"no such table: Album","error_v2":{"message":"no such table: Album","sqlite":{"code":1,"extended_code":1}}}]`},
		{"single table", []string{"Album"}, expRows},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf strings.Builder
			if n, err := db.Dump(&buf, tc.tables...); err != nil {
				t.Fatalf("dump %s: %v", tc.name, err)
			} else if n != buf.Len() {
				t.Fatalf("dump byte count: got %d, want %d", n, buf.Len())
			}

			// load dump into new DB
			newDB, _ := mustCreateOnDiskDatabase(t)
			defer newDB.Close()

			if _, err := newDB.ExecuteStringStmt(buf.String()); err != nil {
				t.Fatalf("load %s: %v", tc.name, err)
			}

			// verify row count in new DB
			rows, err := newDB.QueryStringStmt("SELECT COUNT(*) FROM Album")
			if err != nil {
				t.Fatalf("query %s: %v", tc.name, err)
			}
			if got := asJSON(rows); got != tc.want {
				t.Fatalf("%s: got %s want %s", tc.name, got, tc.want)
			}
		})
	}
}

// Test_DumpQuotedIdentifiers tests dumping when a column name contains a double quote or
// table name contains an apostrophe.
func Test_DumpQuotedIdentifiers(t *testing.T) {
	for _, tc := range []struct{ name, table, column string }{
		{"column double quote", "items", `a"b`},
		{"column single quote", "items", "a'b"},
		{"table single quote", "a'b", "value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, err := Open(filepath.Join(t.TempDir(), "src.db"), false, true)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			ident := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
			mustExecute(src, fmt.Sprintf("CREATE TABLE %s (%s TEXT)", ident(tc.table), ident(tc.column)))
			mustExecute(src, fmt.Sprintf("INSERT INTO %s VALUES ('saved value')", ident(tc.table)))
			var dump bytes.Buffer
			if _, err := src.Dump(&dump); err != nil {
				t.Fatal(err)
			}
			dst, err := Open(filepath.Join(t.TempDir(), "dst.db"), false, true)
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			results, err := dst.ExecuteStringStmt(dump.String())
			if err != nil {
				t.Fatal(err)
			}
			for _, result := range results {
				if result.GetE().GetError() != "" {
					t.Fatalf("restore: %s; dump: %s", result.GetE().GetError(), dump.String())
				}
			}
			rows, err := dst.QueryStringStmt(fmt.Sprintf("SELECT %s FROM %s", ident(tc.column), ident(tc.table)))
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].Error != "" || len(rows[0].Values) != 1 || rows[0].Values[0].Parameters[0].GetS() != "saved value" {
				t.Fatalf("dump lost data: %v; dump: %s", rows, dump.String())
			}
		})
	}
}

// Test_DumpTextWithNUL checks that an SQL dump preserves TEXT and BLOB
// values even when the destination uses a different database encoding.
func Test_DumpTextWithNUL(t *testing.T) {
	for _, encoding := range []string{"UTF-8", "UTF-16le", "UTF-16be"} {
		t.Run(encoding, func(t *testing.T) {
			src, _ := mustCreateOnDiskDatabaseWAL(t)
			defer src.Close()
			mustSetWriterPragma(t, src, "encoding", "'"+encoding+"'")
			mustExecute(src, "CREATE TABLE t(v)")
			if got := mustQuery(src, "PRAGMA encoding")[0].Values[0].Parameters[0].GetS(); got != encoding {
				t.Fatalf("database encoding = %q, want %q", got, encoding)
			}
			mustExecute(src, `INSERT INTO t VALUES
				('a' || char(0) || 'b''c'),
				(char(0) || '한글' || char(0)),
				('~0~1~' || char(0,0) || '~0'),
				(X'610062'), ('ordinary'), (NULL)`)

			var dump bytes.Buffer
			if _, err := src.Dump(&dump); err != nil {
				t.Fatal(err)
			}
			dst, _ := mustCreateOnDiskDatabaseWAL(t)
			defer dst.Close()
			mustExecute(dst, dump.String())

			const query = `SELECT typeof(v), v FROM t ORDER BY rowid`
			want := asJSON(mustQuery(src, query))
			if got := asJSON(mustQuery(dst, query)); got != want {
				t.Fatalf("restored rows: %s, want %s\ndump:\n%s", got, want, dump.String())
			}
		})
	}
}

// Test_DB_DumpConcurrentWrite verifies that Dump reads schema and data from one
// database snapshot when a write commits partway through the dump. Both tables
// initially contain 0. During dumping, one transaction changes both values to 1
// and creates an index on b. The dump must contain the original values and omit
// the new index; the final query confirms that the live database contains 1 in
// both tables. Without a read transaction spanning Dump, the output contains
// a's old value, b's new value, and the newly created index.
//
// The test uses the supplied writer to trigger the update at a deterministic
// point, using only exported DB methods and without goroutines or sleeps. This
// relies on Dump's current implementation: it processes tables in name order,
// reads a table's data, and passes each complete INSERT statement to Write before
// reading the next table's data. The write beginning with INSERT INTO "a" therefore
// occurs after a has been read but before b's data or the indexes, triggers, and
// views have been read. The writer callback commits the update synchronously, so Dump cannot
// advance to those reads until the callback returns. Statement boundaries come
// from Dump's explicit Write calls, not from line terminators or an io.Writer
// guarantee.
//
// This deliberately couples the test to Dump's output chunks and read ordering.
// The updated assertion catches a callback that never fires, but does not prove
// that it fired before b was read. If Dump is changed to buffer output, combine
// writes, reorder tables, or prefetch data or schema objects, revisit the trigger
// and its ordering assumptions. Merely adjusting the prefix could leave a passing
// test that no longer exercises the intended interleaving.
func Test_DB_DumpConcurrentWrite(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE TABLE a(v INTEGER); CREATE TABLE b(v INTEGER)`)
	mustExecute(db, `INSERT INTO a VALUES(0); INSERT INTO b VALUES(0)`)

	var buf strings.Builder
	updated := false
	w := dumpWriterFunc(func(p []byte) (int, error) {
		if !updated && strings.HasPrefix(string(p), `INSERT INTO "a"`) {
			// Update both tables after Dump has read a, but before it reads b.
			updated = true
			r, err := db.Execute(&command.Request{
				Transaction: true,
				Statements: []*command.Statement{
					{Sql: `UPDATE a SET v=1`},
					{Sql: `UPDATE b SET v=1`},
					{Sql: `CREATE INDEX idx_b ON b(v)`},
				},
			}, false)
			if err != nil {
				t.Fatalf("failed to update database during dump: %s", err)
			}
			for _, result := range r {
				if result.GetE().GetError() != "" {
					t.Fatalf("failed to update database during dump: %s", result.GetE().GetError())
				}
			}
		}
		return buf.Write(p)
	})
	if n, err := db.Dump(w); err != nil {
		t.Fatalf("failed to dump database: %s", err)
	} else if n != buf.Len() {
		t.Fatalf("dump byte count: got %d, want %d", n, buf.Len())
	}
	if !updated {
		t.Fatal("database was not updated during dump")
	}
	const exp = `PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE a(v INTEGER);
INSERT INTO "a" VALUES(0);
CREATE TABLE b(v INTEGER);
INSERT INTO "b" VALUES(0);
COMMIT;
`
	if got := buf.String(); got != exp {
		t.Fatalf("dump contains inconsistent schema or data\nexp: %s\ngot: %s", exp, got)
	}

	rows, err := db.QueryStringStmt(`SELECT a.v, b.v FROM a, b`)
	if err != nil {
		t.Fatalf("failed to query updated database: %s", err)
	}
	if exp, got := `[{"columns":["v","v"],"types":["integer","integer"],"values":[[1,1]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected current data\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_DumpWriteError(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	db.SetMaxReadOnlyConns(1)
	mustExecute(db, `CREATE TABLE foo(v INTEGER); INSERT INTO foo VALUES(0)`)

	writeErr := errors.New("dump write failed")
	var written strings.Builder
	w := dumpWriterFunc(func(p []byte) (int, error) {
		if strings.HasPrefix(string(p), `INSERT INTO`) {
			n, _ := written.Write(p[:3])
			return n, writeErr
		}
		return written.Write(p)
	})
	if n, err := db.Dump(w); !errors.Is(err, writeErr) {
		t.Fatalf("unexpected dump error: %v", err)
	} else if n != written.Len() {
		t.Fatalf("dump byte count on error: got %d, want %d", n, written.Len())
	}

	// The failed dump must release its read transaction before returning the
	// connection to the pool. A subsequent dump must see the new value.
	mustExecute(db, `UPDATE foo SET v=1`)
	var buf strings.Builder
	if n, err := db.Dump(&buf); err != nil {
		t.Fatalf("failed to dump after write error: %s", err)
	} else if n != buf.Len() {
		t.Fatalf("dump byte count: got %d, want %d", n, buf.Len())
	}
	if !strings.Contains(buf.String(), `INSERT INTO "foo" VALUES(1);`) {
		t.Fatalf("dump did not see updated data: %s", buf.String())
	}
}

func Test_DB_DumpPartialWriteCount(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	mustExecute(db, `CREATE TABLE foo(v INTEGER); INSERT INTO foo VALUES(1)`)

	// Accept the first 50 bytes of the dump, then fail.
	const limit = 50
	writeErr := errors.New("destination full")
	var buf strings.Builder
	w := dumpWriterFunc(func(p []byte) (int, error) {
		remaining := limit - buf.Len()
		if len(p) > remaining {
			n, _ := buf.Write(p[:remaining])
			return n, writeErr
		}
		return buf.Write(p)
	})

	n, err := db.Dump(w)
	if !errors.Is(err, writeErr) {
		t.Fatalf("expected writer error, got %v", err)
	}
	if buf.Len() != limit {
		t.Fatalf("bytes written: got %d, want %d", buf.Len(), limit)
	}
	if n != limit {
		t.Fatalf("dump byte count: got %d, want %d", n, limit)
	}
}

func Test_DB_DumpClosed(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	if n, err := db.Dump(&buf); err == nil || n != 0 || buf.Len() != 0 {
		t.Fatalf("closed database dump: count=%d, written=%d, error=%v", n, buf.Len(), err)
	}
}

type dumpWriterFunc func([]byte) (int, error)

func (f dumpWriterFunc) Write(p []byte) (int, error) {
	return f(p)
}

// Test_SchemaObjects_Filter checks which schema objects a dump of selected tables
// carries, without a database connection.
func Test_SchemaObjects_Filter(t *testing.T) {
	objs := schemaObjects{
		{name: "idx_t1_name", typ: "index", tblName: "t1"},
		{name: "idx_t2_v", typ: "index", tblName: "t2"},
		{name: "trg_t1", typ: "trigger", tblName: "t1"},
		{name: "v_t1_t2", typ: "view"},
	}
	all := []string{"idx_t1_name", "idx_t2_v", "trg_t1", "v_t1_t2"}

	tests := []struct {
		name   string
		tables []string
		want   []string
	}{
		{"no tables keeps every object", nil, all},
		{"empty table list keeps every object", []string{}, all},
		{"one table keeps its index and trigger, and every view", []string{"t1"}, []string{"idx_t1_name", "trg_t1", "v_t1_t2"}},
		{"two tables keep both", []string{"t2", "t1"}, all},
		{"table names are case insensitive", []string{"T1"}, []string{"idx_t1_name", "trg_t1", "v_t1_t2"}},
		{"a table with no objects keeps the views only", []string{"t3"}, []string{"v_t1_t2"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			for _, o := range objs.Filter(tc.tables) {
				got = append(got, o.name)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// Test_DB_DumpSelectedTables checks that a dump of selected tables loads into an
// empty database, carrying the schema objects of those tables and not those of
// the whole database.
func Test_DB_DumpSelectedTables(t *testing.T) {
	db, _ := mustCreateDumpSchemaFixture(t)
	defer db.Close()

	var buf strings.Builder
	if n, err := db.Dump(&buf, "t1"); err != nil {
		t.Fatalf("dump t1: %s", err.Error())
	} else if n != buf.Len() {
		t.Fatalf("dump byte count: got %d, want %d", n, buf.Len())
	}

	newDB, _ := mustCreateOnDiskDatabase(t)
	defer newDB.Close()

	resps, err := newDB.ExecuteStringStmt(buf.String())
	if err != nil {
		t.Fatalf("loading dump: %s", err.Error())
	}
	for _, r := range resps {
		if r.GetE().GetError() != "" {
			t.Fatalf("loading dump: %s", r.GetE().GetError())
		}
	}

	expObjects := `[{"columns":["obj"],"types":["text"],"values":[["index:idx_t1_name"],["trigger:trg_t1"],["view:v_t1_t2"]]}]`
	rows := mustQuery(newDB, `SELECT "type" || ':' || "name" AS obj FROM "sqlite_master"
							  WHERE "sql" NOT NULL AND "name" NOT LIKE 'sqlite_%'
							  AND "type" IN ('index', 'trigger', 'view') ORDER BY obj`)
	if got := asJSON(rows); got != expObjects {
		t.Fatalf("schema objects of a filtered dump:\ngot  %s\nwant %s", got, expObjects)
	}

	expTables := `[{"columns":["obj"],"types":["text"],"values":[["table:t1"]]}]`
	rows = mustQuery(newDB, `SELECT "type" || ':' || "name" AS obj FROM "sqlite_master"
							 WHERE "sql" NOT NULL AND "name" NOT LIKE 'sqlite_%'
							 AND "type" = 'table' ORDER BY obj`)
	if got := asJSON(rows); got != expTables {
		t.Fatalf("tables of a filtered dump: got %s want %s", got, expTables)
	}

	expRows := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"a"],[2,"b"]]}]`
	gotRows, err := newDB.QueryStringStmt(`SELECT id, name FROM t1 ORDER BY id`)
	if err != nil {
		t.Fatalf("query t1: %s", err.Error())
	}
	if s := asJSON(gotRows); s != expRows {
		t.Fatalf("rows of a filtered dump: got %s want %s", s, expRows)
	}
}

// Test_DB_DumpSelectedTables_Case tests that a table is selected for a dump
// whatever the case its name is given in. SQLite treats table names in SQL
// statements as case-insensitive, so "T1" refers to a table created as "t1",
// and the dump must select tables the same way. Otherwise the dump carries the
// table's indexes and triggers without the table, and cannot be loaded.
func Test_DB_DumpSelectedTables_Case(t *testing.T) {
	db, _ := mustCreateDumpSchemaFixture(t)
	defer db.Close()

	var buf strings.Builder
	if _, err := db.Dump(&buf, "T1"); err != nil {
		t.Fatalf("dump T1: %s", err.Error())
	}

	newDB, _ := mustCreateOnDiskDatabase(t)
	defer newDB.Close()

	resps, err := newDB.ExecuteStringStmt(buf.String())
	if err != nil {
		t.Fatalf("loading dump: %s", err.Error())
	}
	for _, r := range resps {
		if r.GetE().GetError() != "" {
			t.Fatalf("loading dump: %s", r.GetE().GetError())
		}
	}

	expObjects := `[{"columns":["obj"],"types":["text"],"values":[["index:idx_t1_name"],["table:t1"],["trigger:trg_t1"],["view:v_t1_t2"]]}]`
	rows := mustQuery(newDB, `SELECT "type" || ':' || "name" AS obj FROM "sqlite_master"
							  WHERE "sql" NOT NULL AND "name" NOT LIKE 'sqlite_%' ORDER BY obj`)
	if got := asJSON(rows); got != expObjects {
		t.Fatalf("schema objects of a filtered dump:\ngot  %s\nwant %s", got, expObjects)
	}
}

// Test_DB_DumpVirtualTable tests that a dump of a database holding a virtual
// table loads into an empty database, and that the virtual table can then be
// searched and written to. It does so for a dump of the whole database, and
// for a dump of the virtual table alone.
func Test_DB_DumpVirtualTable(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	mustExecute(db, `CREATE VIRTUAL TABLE docs USING fts5(body)`)
	mustExecute(db, `INSERT INTO docs(body) VALUES('hello raft')`)

	tests := []struct {
		name   string
		tables []string
	}{
		{"full dump", nil},
		{"virtual table only", []string{"docs"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf strings.Builder
			if _, err := db.Dump(&buf, tc.tables...); err != nil {
				t.Fatalf("dump: %s", err.Error())
			}

			newDB, _ := mustCreateOnDiskDatabaseWAL(t)
			defer newDB.Close()

			resps, err := newDB.ExecuteStringStmt(buf.String())
			if err != nil {
				t.Fatalf("loading dump: %s", err.Error())
			}
			for _, r := range resps {
				if r.GetE().GetError() != "" {
					t.Fatalf("loading dump: %s\ndump:\n%s", r.GetE().GetError(), buf.String())
				}
			}

			rows := mustQuery(newDB, `SELECT rowid, body FROM docs WHERE docs MATCH 'raft'`)
			if exp, got := `[{"columns":["rowid","body"],"types":["integer","text"],"values":[[1,"hello raft"]]}]`, asJSON(rows); exp != got {
				t.Fatalf("search of loaded virtual table: got %s, want %s", got, exp)
			}

			mustExecute(newDB, `INSERT INTO docs(body) VALUES('hello sqlite')`)
			rows = mustQuery(newDB, `SELECT rowid, body FROM docs WHERE docs MATCH 'hello' ORDER BY rowid`)
			if exp, got := `[{"columns":["rowid","body"],"types":["integer","text"],"values":[[1,"hello raft"],[2,"hello sqlite"]]}]`, asJSON(rows); exp != got {
				t.Fatalf("search of loaded virtual table after insert: got %s, want %s", got, exp)
			}
		})
	}
}

// mustCreateDumpSchemaFixture creates a database holding three tables, an index
// and a trigger per table, and a view.
func mustCreateDumpSchemaFixture(t *testing.T) (*DB, string) {
	db, path := mustCreateOnDiskDatabaseWAL(t)
	mustExecute(db, `CREATE TABLE t1 (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	mustExecute(db, `CREATE TABLE t2 (id INTEGER NOT NULL PRIMARY KEY, v TEXT)`)
	mustExecute(db, `CREATE TABLE t3 (id INTEGER NOT NULL PRIMARY KEY, w TEXT)`)
	mustExecute(db, `CREATE INDEX idx_t1_name ON t1(name)`)
	mustExecute(db, `CREATE INDEX idx_t2_v ON t2(v)`)
	mustExecute(db, `CREATE INDEX idx_t3_w ON t3(w)`)
	mustExecute(db, `INSERT INTO t1(id, name) VALUES(1, 'a')`)
	mustExecute(db, `INSERT INTO t1(id, name) VALUES(2, 'b')`)
	mustExecute(db, `INSERT INTO t2(id, v) VALUES(1, 'c')`)
	mustExecute(db, `CREATE TRIGGER trg_t1 AFTER INSERT ON t1 BEGIN UPDATE t1 SET name = 'z' WHERE id = NEW.id; END`)
	mustExecute(db, `CREATE TRIGGER trg_t2 AFTER INSERT ON t2 BEGIN UPDATE t2 SET v = 'y' WHERE id = NEW.id; END`)
	mustExecute(db, `CREATE VIEW v_t1_t2 AS SELECT a.id FROM t1 a JOIN t2 b ON a.id = b.id`)
	return db, path
}

func Test_DB_Serialize(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(3, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	_, err = db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}

	dstPath := mustTempFile(t)

	// Get the bytes, and write to a temp file.
	b, err := db.Serialize()
	if err != nil {
		t.Fatalf("failed to serialize database: %s", err.Error())
	}

	if !IsDELETEModeEnabled(b) {
		t.Fatalf("expected DELETE mode to be enabled")
	}

	err = os.WriteFile(dstPath, b, 0644)
	if err != nil {
		t.Fatalf("failed to write serialized database to file: %s", err.Error())
	}

	newDB, err := Open(dstPath, false, false)
	if err != nil {
		t.Fatalf("failed to open on-disk serialized database: %s", err.Error())
	}
	defer newDB.Close()
	ro, err := newDB.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[3,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_Copy(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(3, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	_, err = db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}

	dstFile := mustTempFile(t)
	dstDB, err := Open(dstFile, false, false)
	if err != nil {
		t.Fatalf("failed to open destination database: %s", err)
	}
	defer dstDB.Close()

	err = db.Copy(dstDB)
	if err != nil {
		t.Fatalf("failed to copy database: %s", err.Error())
	}

	d, err := IsDELETEModeEnabledSQLiteFile(dstFile)
	if err != nil {
		t.Fatalf("failed to check if destination file is in DELETE mode: %s", err.Error())
	}
	if !d {
		t.Fatalf("Destination file not marked in DELETE mode")
	}

	ro, err := dstDB.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[3,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_DB_Backup(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()

	for _, vacuum := range []bool{false, true} {
		_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
		if err != nil {
			t.Fatalf("failed to create table: %s", err.Error())
		}
		_, err = db.ExecuteStringStmt("CREATE TABLE baz (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
		if err != nil {
			t.Fatalf("failed to create table: %s", err.Error())
		}

		req := &command.Request{
			Transaction: true,
			Statements: []*command.Statement{
				{
					Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
				},
				{
					Sql: `INSERT INTO foo(id, name) VALUES(2, "fiona")`,
				},
				{
					Sql: `INSERT INTO foo(id, name) VALUES(3, "fiona")`,
				},
				{
					Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
				},
			},
		}
		_, err = db.Execute(req, false)
		if err != nil {
			t.Fatalf("failed to insert records: %s", err.Error())
		}

		dstDB := mustTempFile(t)

		sz, err := db.Backup(dstDB, vacuum)
		if err != nil {
			t.Fatalf("failed to backup database: %s", err.Error())
		}
		if exp, got := mustFileSize(dstDB), sz; exp != got {
			t.Fatalf("returned backup size is incorrect, exp %d, got %d", exp, got)
		}
		d, err := IsDELETEModeEnabledSQLiteFile(dstDB)
		if err != nil {
			t.Fatalf("failed to check if backup file is in DELETE mode: %s", err.Error())
		}
		if !d {
			t.Fatalf("Backup file not marked in DELETE mode")
		}

		newDB, err := Open(dstDB, false, false)
		if err != nil {
			t.Fatalf("failed to open backup database: %s", err.Error())
		}
		defer newDB.Close()
		ro, err := newDB.QueryStringStmt(`SELECT * FROM foo`)
		if err != nil {
			t.Fatalf("failed to query table: %s", err.Error())
		}
		if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[3,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
		ro, err = newDB.QueryStringStmt(`SELECT name FROM sqlite_master`)
		if err != nil {
			t.Fatalf("failed to query table: %s", err.Error())
		}
		if exp, got := `[{"columns":["name"],"types":["text"],"values":[["foo"],["baz"]]}]`, asJSON(ro); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

func Test_DB_BackupFail(t *testing.T) {
	db, _ := mustCreateOnDiskDatabaseWAL(t)
	defer db.Close()
	_, err := db.Backup("/non-writable-path/surely/this/does/not/exist", false)
	if err == nil {
		t.Fatal("expected error when copying to non-writable location")
	}
}
