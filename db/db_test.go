package db

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/command/encoding"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/random"

	"github.com/rqlite/go-sqlite3"
)

// Test_OpenNonExistentDatabase tests that opening a nonexistent database
// works OK. It should.
func Test_OpenNonExistentDatabase(t *testing.T) {
	path := mustTempPath()
	defer fsutil.Remove(path)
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

func Test_OpenEmptyInDELETEMode(t *testing.T) {
	path := mustTempPath()
	defer fsutil.Remove(path)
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
	path := mustTempPath()
	defer fsutil.Remove(path)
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
	path := mustTempPath()
	defer fsutil.Remove(path)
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
	path := mustTempPath()
	defer fsutil.Remove(path)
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
	path := mustTempPath()
	defer fsutil.Remove(path)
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

func Test_SetMaxReadOnlyConns(t *testing.T) {
	path := mustTempPath()
	defer fsutil.Remove(path)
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

func Test_DBPaths(t *testing.T) {
	dbWAL, pathWAL := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(pathWAL)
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

	db, path := mustCreateOnDiskDatabase()
	defer fsutil.Remove(path)
	defer db.Close()
	if exp, got := path, db.Path(); exp != got {
		t.Fatalf("expected path %s, got %s", exp, got)
	}
	if exp, got := "", db.WALPath(); exp != got {
		t.Fatalf("expected WAL path %s, got %s", exp, got)
	}
}

// Test_TableCreation tests basic operation of a database
func Test_TableCreation(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	testQ := func() {
		t.Helper()
		q, err := db.QueryStringStmt("SELECT * FROM foo")
		if err != nil {
			t.Fatalf("failed to query empty table: %s", err.Error())
		}
		if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(q); exp != got {
			t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
		}
	}

	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	testQ()

	// Confirm checkpoint works without error.
	if _, err := db.Checkpoint(CheckpointRestart); err != nil {
		t.Fatalf("failed to checkpoint database: %s", err.Error())
	}
	testQ()
}

func Test_Query_PragmaJournal_ReadOnly(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.QueryStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to attempt to create table: %s", err.Error())
	}
	if exp, got := `[{"error":"attempt to change database via query operation","error_v2":{"message":"attempt to write a readonly database","sqlite":{"code":8,"extended_code":8}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// A journal-mode change is not a data write, so it is not remapped to the
	// legacy error above. Exactly how it fails -- lock contention, read-only
	// pager, etc. -- is incidental. What matters is that it returns an error
	// and the journal mode does not actually change. Pragma policy is enforced
	// by the Store via PragmaCheckRequest before statements reach this layer.
	r, err = db.QueryStringStmt("PRAGMA journal_mode=DELETE")
	if err != nil {
		t.Fatalf("failed to attempt to change journaling mode: %s", err.Error())
	}
	if len(r) != 1 || r[0].Error == "" {
		t.Fatalf("expected error attempting to change journal mode via query, got %s", asJSON(r))
	}

	r, err = db.QueryStringStmt("PRAGMA journal_mode")
	if err != nil {
		t.Fatalf("failed to query journal mode: %s", err.Error())
	}
	if exp, got := `[{"columns":["journal_mode"],"types":["text"],"values":[["wal"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for journal mode query, expected %s, got %s", exp, got)
	}
}

// Test_LoadExtensionDisabled tests that loading extensions is disabled
// by default.
func Test_LoadExtensionDisabled(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`load_extension("foo")`)
	if err != nil {
		t.Fatalf("error executing insertion into table: %s", err.Error())
	}
	if exp, got := `[{"error":"near \"load_extension\": syntax error","error_v2":{"message":"near \"load_extension\": syntax error","sqlite":{"code":1,"extended_code":1}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

func Test_DBSums(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
	path := mustTempFile()
	defer fsutil.Remove(path)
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

func Test_DBOptimize(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
	if exp, got := `[{"last_insert_id":100,"rows_affected":1}]`, asJSON(r); exp != got { // 100 because of the 100 records already in the table.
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

// Test_TableCreationFK ensures foreign key constraints work
func Test_TableCreationFK(t *testing.T) {
	createTableFoo := "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"
	createTableBar := "CREATE TABLE bar (fooid INTEGER NOT NULL PRIMARY KEY, FOREIGN KEY(fooid) REFERENCES foo(id))"
	insertIntoBar := "INSERT INTO bar(fooid) VALUES(1)"

	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.ExecuteStringStmt(createTableFoo)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = db.ExecuteStringStmt(createTableBar)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = db.ExecuteStringStmt(insertIntoBar)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Do same test, but this time explicitly enable FK constraints after open.
	dbFKPragma, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer dbFKPragma.Close()

	_, err = dbFKPragma.ExecuteStringStmt("PRAGMA foreign_keys = ON")
	if err != nil {
		t.Fatalf("failed to enable FK constraints via PRAGMA: %s", err.Error())
	}

	r, err = dbFKPragma.ExecuteStringStmt(createTableFoo)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = dbFKPragma.ExecuteStringStmt(createTableBar)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = dbFKPragma.ExecuteStringStmt(insertIntoBar)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}
	if exp, got := `[{"error":"FOREIGN KEY constraint failed","error_v2":{"message":"FOREIGN KEY constraint failed","sqlite":{"code":19,"extended_code":787}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	// Do same testing with FK constraints enabled at open time.
	dbFK, path := mustCreateOnDiskDatabaseWALFK()
	defer fsutil.Remove(path)
	defer dbFK.Close()

	if !dbFK.FKEnabled() {
		t.Fatal("FK constraints not marked as enabled")
	}

	r, err = dbFK.ExecuteStringStmt(createTableFoo)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = dbFK.ExecuteStringStmt(createTableBar)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}

	r, err = dbFK.ExecuteStringStmt(insertIntoBar)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}
	if exp, got := `[{"error":"FOREIGN KEY constraint failed","error_v2":{"message":"FOREIGN KEY constraint failed","sqlite":{"code":19,"extended_code":787}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
}

func Test_ConcurrentQueries(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	r, err := db.ExecuteStringStmt(`CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	if exp, got := `[{}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	for i := range 5000 {
		r, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("fiona")`)
		if err != nil {
			t.Fatalf("failed to insert record: %s", err.Error())
		}
		if exp, got := fmt.Sprintf(`[{"last_insert_id":%d,"rows_affected":1}]`, i+1), asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			ro, err := db.QueryStringStmt(`SELECT COUNT(*) FROM foo`)
			if err != nil {
				t.Logf("failed to query table: %s", err.Error())
			}
			if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[5000]]}]`, asJSON(ro); exp != got {
				t.Logf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
			}
		})
	}
	wg.Wait()
}

func Test_SQLForceQuery(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Try it with force, then without, and check that both writes took place.
	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING *`,
				ForceQuery: true,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	req.Statements[0].Sql = `INSERT INTO foo(id, name) VALUES(2, "fiona") RETURNING *`
	req.Statements[0].ForceQuery = false
	r, err = db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":2,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}

	// Now ensure it also works with Request (unified endpoint support)
	req.Statements[0].Sql = `INSERT INTO foo(id, name) VALUES(3, "fiona") RETURNING *`
	req.Statements[0].ForceQuery = true
	r, err = db.Request(req, false)
	if err != nil {
		t.Fatalf("failed to insert records via Request: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[3,"fiona"]]}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_SQLForceQuery_Error(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	tests := []struct {
		sql        string
		forceQuery bool
		exp        string
	}{
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING name AS`,
			forceQuery: true,
			exp:        `[{"error":"incomplete input","error_v2":{"message":"incomplete input","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING xxx`,
			forceQuery: false,
			exp:        `[{"error":"no such column: xxx","error_v2":{"message":"no such column: xxx","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING xxx`,
			forceQuery: true,
			exp:        `[{"error":"no such column: xxx","error_v2":{"message":"no such column: xxx","sqlite":{"code":1,"extended_code":1}}}]`,
		},
		{
			sql:        `INSERT INTO foo(id, name) VALUES(1, "fiona") RETURNING name AS`,
			forceQuery: false,
			exp:        `[{"error":"incomplete input","error_v2":{"message":"incomplete input","sqlite":{"code":1,"extended_code":1}}}]`,
		},
	}
	for _, test := range tests {
		req := &command.Request{
			Statements: []*command.Statement{
				{
					Sql:        test.sql,
					ForceQuery: test.forceQuery,
				},
			},
		}
		r, err := db.Execute(req, false)
		if err != nil {
			t.Fatalf("failed to insert records: %s", err.Error())
		}
		if exp, got := test.exp, asJSON(r); exp != got {
			t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
		}
	}
}

func Test_SimpleTransaction(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1},{"last_insert_id":3,"rows_affected":1},{"last_insert_id":4,"rows_affected":1}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"fiona"],[2,"fiona"],[3,"fiona"],[4,"fiona"]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

func Test_PartialFailTransaction(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
				Sql: `INSERT INTO foo(id, name) VALUES(1, "fiona")`,
			},
			{
				Sql: `INSERT INTO foo(id, name) VALUES(4, "fiona")`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	if exp, got := `[{"last_insert_id":1,"rows_affected":1},{"last_insert_id":2,"rows_affected":1},{"error":"UNIQUE constraint failed: foo.id","error_v2":{"message":"UNIQUE constraint failed: foo.id","sqlite":{"code":19,"extended_code":1555}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
	ro, err := db.QueryStringStmt(`SELECT * FROM foo`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_PartialFailTransactionReturning tests that a transaction is rolled back
// when a statement with a RETURNING clause fails.
func Test_PartialFailTransactionReturning(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	_, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT UNIQUE)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = db.ExecuteStringStmt("CREATE TABLE bar (counter INTEGER NOT NULL)")
	if err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}
	_, err = db.ExecuteStringStmt("INSERT INTO bar (counter) VALUES (0)")
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}

	// First insert succeeds.
	_, err = db.ExecuteStringStmt(`INSERT INTO foo(name) VALUES("test")`)
	if err != nil {
		t.Fatalf("failed to insert record: %s", err.Error())
	}

	// Now try a transaction where the first statement (with RETURNING) fails
	// due to a UNIQUE constraint, and the second statement updates a counter.
	// The entire transaction should be rolled back.
	req := &command.Request{
		Transaction: true,
		Statements: []*command.Statement{
			{
				Sql:        `INSERT INTO foo(name) VALUES("test") RETURNING id, name`,
				ForceQuery: true,
			},
			{
				Sql: `UPDATE bar SET counter = counter + 1`,
			},
		},
	}
	r, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to execute: %s", err.Error())
	}
	if exp, got := `[{"error":"UNIQUE constraint failed: foo.name","error_v2":{"message":"UNIQUE constraint failed: foo.name","sqlite":{"code":19,"extended_code":2067}}}]`, asJSON(r); exp != got {
		t.Fatalf("unexpected results for execute\nexp: %s\ngot: %s", exp, got)
	}

	// Verify the counter was NOT incremented (transaction rolled back).
	ro, err := db.QueryStringStmt(`SELECT counter FROM bar`)
	if err != nil {
		t.Fatalf("failed to query table: %s", err.Error())
	}
	if exp, got := `[{"columns":["counter"],"types":["integer"],"values":[[0]]}]`, asJSON(ro); exp != got {
		t.Fatalf("unexpected results for query\nexp: %s\ngot: %s", exp, got)
	}
}

// Test_WALDatabaseCreatedOK tests that a WAL file is created, and that
// a checkpoint succeeds.
func Test_WALDatabaseCreatedOK(t *testing.T) {
	path := mustTempFile()
	defer fsutil.Remove(path)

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
	deletePath := mustTempFile()
	defer fsutil.Remove(deletePath)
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
	walPath := mustTempFile()
	defer fsutil.Remove(walPath)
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
		db, path := mustCreateOnDiskDatabase()
		defer fsutil.Remove(path)
		defer db.Close()
		t.Run(tc.name+":disk", func(t *testing.T) {
			tc.testFunc(t, db)
		})

		db, path = mustCreateOnDiskDatabaseWAL()
		defer fsutil.Remove(path)
		defer db.Close()
		t.Run(tc.name+":wal", func(t *testing.T) {
			tc.testFunc(t, db)
		})
	}
}

// Test_ParallelOperationsInMemory runs multiple accesses concurrently, ensuring
// that correct results are returned in every goroutine. It's not 100% that this
// test would bring out a bug, but it's almost 100%.
//
// See https://github.com/mattn/go-sqlite3/issues/959#issuecomment-890283264
func Test_ParallelOperationsInMemory(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()

	if _, err := db.ExecuteStringStmt("CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	if _, err := db.ExecuteStringStmt("CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	if _, err := db.ExecuteStringStmt("CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("failed to create table: %s", err.Error())
	}

	// Confirm schema is as expected, when checked from same goroutine.
	if rows, err := db.QueryStringStmt(`SELECT sql FROM sqlite_master`); err != nil {
		t.Fatalf("failed to query for schema after creation: %s", err.Error())
	} else {
		if exp, got := `[{"columns":["sql"],"types":["text"],"values":[["CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"]]}]`, asJSON(rows); exp != got {
			t.Fatalf("schema not as expected during after creation, exp %s, got %s", exp, got)
		}
	}

	var exWg sync.WaitGroup
	exWg.Add(3)

	foo := make(chan time.Time)
	bar := make(chan time.Time)
	qux := make(chan time.Time)
	done := make(chan bool)

	ticker := time.NewTicker(1 * time.Millisecond)
	go func() {
		for {
			select {
			case t := <-ticker.C:
				foo <- t
				bar <- t
				qux <- t
			case <-done:
				close(foo)
				close(bar)
				close(qux)
				return
			}
		}
	}()

	go func() {
		defer exWg.Done()
		for range foo {
			if _, err := db.ExecuteStringStmt(`INSERT INTO foo(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into foo: %s", err.Error())
			}
		}
	}()
	go func() {
		defer exWg.Done()
		for range bar {
			if _, err := db.ExecuteStringStmt(`INSERT INTO bar(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into bar: %s", err.Error())
			}
		}
	}()
	go func() {
		defer exWg.Done()
		for range qux {
			if _, err := db.ExecuteStringStmt(`INSERT INTO qux(id, name) VALUES(1, "fiona")`); err != nil {
				t.Logf("failed to insert records into qux: %s", err.Error())
			}
		}
	}()

	var qWg sync.WaitGroup
	qWg.Add(3)
	for i := range 3 {
		go func(j int) {
			defer qWg.Done()
			var n int
			for {
				if rows, err := db.QueryStringStmt(`SELECT sql FROM sqlite_master`); err != nil {
					t.Logf("failed to query for schema during goroutine %d execution: %s", j, err.Error())
				} else {
					n++
					if exp, got := `[{"columns":["sql"],"types":["text"],"values":[["CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE bar (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"],["CREATE TABLE qux (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"]]}]`, asJSON(rows); exp != got {
						t.Logf("schema not as expected during goroutine execution, exp %s, got %s, after %d queries", exp, got, n)
					}
				}
				if n == 500000 {
					break
				}
			}
		}(i)
	}
	qWg.Wait()

	close(done)
	exWg.Wait()
}

func mustSetupDBForTimeoutTests(t *testing.T, n int) (*DB, string) {
	db, path := mustCreateOnDiskDatabase()

	req := &command.Request{
		Statements: []*command.Statement{
			{
				Sql: `CREATE TABLE IF NOT EXISTS test_table (
					key1      VARCHAR(64) PRIMARY KEY,
					key_id    VARCHAR(64) NOT NULL,
					key2      VARCHAR(64) NOT NULL,
					key3      VARCHAR(64) NOT NULL,
					key4      VARCHAR(64) NOT NULL,
					key5      VARCHAR(64) NOT NULL,
					key6      VARCHAR(64) NOT NULL,
					data      BLOB        NOT NULL
				);`,
			},
		},
	}

	for i := range n {
		args := []any{
			random.String(),
			fmt.Sprint(i),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
			random.String(),
		}
		req.Statements = append(req.Statements, &command.Statement{
			Sql: fmt.Sprintf(`INSERT INTO test_table
			(key1, key_id, key2, key3, key4, key5, key6, data)
			VALUES
			(%q, %q, %q, %q, %q, %q, %q, %q);`, args...),
		})
	}

	// Insert the records, and confirm that they were inserted.
	_, err := db.Execute(req, false)
	if err != nil {
		t.Fatalf("failed to insert records: %s", err.Error())
	}
	qr, err := db.QueryStringStmt("SELECT COUNT(*) FROM test_table")
	if err != nil {
		t.Fatalf("error counting rows: %s", err.Error())
	}
	if want, got := fmt.Sprintf(`[{"columns":["COUNT(*)"],"types":["integer"],"values":[[%d]]}]`, n), asJSON(qr); want != got {
		t.Fatalf("want response %s, got %s", want, got)
	}
	return db, path
}

func Test_ExecShouldTimeout(t *testing.T) {
	if isAppveyor() {
		// https://ci.appveyor.com/project/otoolep/rqlite/builds/50289450
		t.Skip("skipping test on Appveyor")
	}
	db, path := mustSetupDBForTimeoutTests(t, 7500)
	defer fsutil.Remove(path)
	defer db.Close()

	// Execute a query, using a timeout that is enough to get the timeout error
	// the test wants.
	//
	// Where the timeout surfaces depends on where the deadline expires:
	// - Inside ExecContext (during query execution) → the SQLite per-row
	// interrupt callback catches it and turns it into a per-statement error.
	// Top-level err is nil, and r[0].GetE().GetError() contains ErrExecuteTimeout.
	// This is what the test expects.
	// - Earlier — while borrowing the writer connection → database/sql returns
	// context.DeadlineExceeded directly. Top-level err != nil, no per-statement
	// error wrapping.
	//
	// 100µs is well under typical Go scheduling jitter on a busy machine. If
	// acquiring a conn from the pool takes longer than 100µs (idle conn already
	// in use, lock contention, GC pause, etc.), the context expires before SQLite
	// even sees the query, and you get the raw context deadline exceeded from Conn().
	q := `
INSERT INTO test_table (key1, key_id, key2, key3, key4, key5, key6, data)
SELECT t1.key1 || t2.key1, t1.key_id || t2.key_id, t1.key2 || t2.key2, t1.key3 || t2.key3, t1.key4 || t2.key4, t1.key5 || t2.key5, t1.key6 || t2.key6, t1.data || t2.data
FROM test_table t1 LEFT OUTER JOIN test_table t2`
	r, err := db.ExecuteStringStmtWithTimeout(q, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to execute: %s", err.Error())
	}

	if len(r) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
	}

	res := r[0]
	if !strings.Contains(res.GetE().GetError(), ErrExecuteTimeout.Error()) {
		t.Fatalf("expected execute timeout, got %s", asJSON(res))
	}
	// A timeout is not a SQLite error, so the structured error carries the
	// message but no SQLite codes.
	if e := res.GetE().GetErrorV2(); e.GetMessage() != res.GetE().GetError() || e.GetSqlite() != nil {
		t.Fatalf("unexpected structured error for a timeout: %v", e)
	}
}

func Test_QueryShouldTimeout(t *testing.T) {
	db, path := mustSetupDBForTimeoutTests(t, 5000)
	defer fsutil.Remove(path)
	defer db.Close()

	q := `SELECT key1, key_id, key2, key3, key4, key5, key6, data
	FROM test_table
	ORDER BY key2 ASC`

	// Without tx....
	r, err := db.QueryStringStmtWithTimeout(q, false, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to run query: %s", err.Error())
	}
	if len(r) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
	}
	res := r[0]
	if !strings.Contains(res.Error, ErrQueryTimeout.Error()) {
		t.Fatalf("expected query timeout, got %s", res.Error)
	}

	// ... and with tx
	r, err = db.QueryStringStmtWithTimeout(q, true, 1*time.Millisecond)
	if err != nil {
		if !strings.Contains(err.Error(), "context deadline exceeded") &&
			!strings.Contains(err.Error(), "transaction has already been committed or rolled back") {
			t.Fatalf("failed to run query: %s", err.Error())
		}
	} else {
		if len(r) != 1 {
			t.Fatalf("expected one result, got %d: %s", len(r), asJSON(r))
		}
		res = r[0]
		if !strings.Contains(res.Error, ErrQueryTimeout.Error()) {
			t.Fatalf("expected query timeout, got %s", res.Error)
		}
	}
}

func Test_RequestShouldTimeout(t *testing.T) {
	db, path := mustSetupDBForTimeoutTests(t, 5000)
	defer fsutil.Remove(path)
	defer db.Close()

	q := `SELECT key1, key_id, key2, key3, key4, key5, key6, data
	FROM test_table
	ORDER BY key2 ASC`
	res, err := db.RequestStringStmtsWithTimeout([]string{q}, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to run query: %s", err.Error())
	}

	if len(res) != 1 {
		t.Fatalf("expected one result, got %d: %s", len(res), asJSON(res))
	}

	r := res[0]
	if !strings.Contains(r.GetQ().Error, ErrQueryTimeout.Error()) {
		t.Fatalf("expected context.DeadlineExceeded, got %s", r.GetQ().Error)
	}
}

func mustCreateOnDiskDatabase() (*DB, string) {
	var err error
	f := mustTempFile()
	db, err := Open(f, false, false)
	if err != nil {
		panic("failed to open database in DELETE mode")
	}
	return db, f
}

func mustCreateOnDiskDatabaseWAL() (*DB, string) {
	var err error
	f := mustTempFile()
	db, err := Open(f, false, true)
	if err != nil {
		panic("failed to open database in WAL mode")
	}
	return db, f
}

func mustCreateOnDiskDatabaseWALFK() (*DB, string) {
	var err error
	f := mustTempFile()
	db, err := Open(f, true, true)
	if err != nil {
		panic("failed to open database in WAL mode")
	}
	return db, f
}

// mustExecute executes a statement, and panics on failure. Used for statements
// that should never fail, even taking into account test setup.
func mustExecute(db *DB, stmt string) {
	r, err := db.ExecuteStringStmt(stmt)
	if err != nil {
		panic(fmt.Sprintf("failed to execute statement: %s", err.Error()))
	}
	if r[0].GetE().GetError() != "" {
		panic(fmt.Sprintf("failed to execute statement: %s", r[0].GetE().GetError()))
	}
}

// mustQuery executes a query, and panics on failure. Used for queries that should
// never fail, even taking into account test setup.
func mustQuery(db *DB, stmt string) []*command.QueryRows {
	r, err := db.QueryStringStmt(stmt)
	if err != nil {
		panic(fmt.Sprintf("failed to query: %s", err.Error()))
	}
	return r
}

func asJSON(v any) string {
	enc := encoding.Encoder{}
	b, err := enc.JSONMarshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to JSON marshal value: %s", err.Error()))
	}
	return string(b)
}

// mustTempPath returns a path which can be used for a temporary file or directory.
// No file will exist at the path.
func mustTempPath() string {
	tmpfile, err := os.CreateTemp("", "rqlite-db-test")
	if err != nil {
		panic(err.Error())
	}
	tmpfile.Close()
	if err := fsutil.Remove(tmpfile.Name()); err != nil {
		panic(err.Error())
	}
	return tmpfile.Name()
}

// mustTempFile returns a path to a temporary file in directory dir. It is up to the
// caller to remove the file once it is no longer needed.
func mustTempFile() string {
	tmpfile, err := os.CreateTemp("", "rqlite-db-test")
	if err != nil {
		panic(err.Error())
	}
	tmpfile.Close()
	return tmpfile.Name()
}

// mustCopyFile copies a src file to a dst file, and panics on any error.
func mustCopyFile(dst, src string) {
	srcFile, err := os.Open(src)
	if err != nil {
		panic(err)
	}
	defer srcFile.Close()

	dstFile, err := os.Create(dst)
	if err != nil {
		panic(err)
	}
	defer dstFile.Close()

	_, err = io.Copy(dstFile, srcFile)
	if err != nil {
		panic(err)
	}
}

func mustCreateClosedFile(path string) {
	f, err := os.Create(path)
	if err != nil {
		panic("failed to create file")
	}
	if err := f.Close(); err != nil {
		panic("failed to close file")
	}
}

func mustStat(path string) os.FileInfo {
	fi, err := os.Stat(path)
	if err != nil {
		panic("failed to stat file")
	}
	return fi
}

func mustFileSize(path string) int64 {
	fi := mustStat(path)
	return fi.Size()
}

func isAppveyor() bool {
	return os.Getenv("APPVEYOR") != ""
}

// Test_DBStats_NoPragmaConnectionLeak verifies that calling Stats() does not
// leave any additional connections open on the rw pool after it returns.
// Previously, pragmas() acquired a separate connection per pragma rather than
// batching them on a single connection, and txStatus() deferred Close() inside
// a loop, keeping all connections alive until the function returned.
func Test_DBStats_NoPragmaConnectionLeak(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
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
		for _, key := range []string{"synchronous", "journal_mode", "foreign_keys", "wal_autocheckpoint", "busy_timeout"} {
			if _, exists := poolPragmas[key]; !exists {
				t.Errorf("pragmas[%q] missing key %q", pool, key)
			}
		}
	}
}

// Test_TransactionTimeout_AutoCheckpointDisabled tests that automatic
// checkpointing remains disabled if a transaction times out, since that can
// cause database/sql to discard the single read-write connection and open a
// replacement.
//
// database/sql only discards the connection if its goroutine watching the
// transaction's context wins a race with DB closing the connection, so the
// test repeatedly times out transactions to make that happen.
func Test_TransactionTimeout_AutoCheckpointDisabled(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	req := timeoutTransactionRequest()
	for i := 0; i < 5000; i++ {
		db.Execute(req, false)
		if n, err := db.GetCheckpointing(); err != nil || n != 0 {
			t.Fatalf("autocheckpointing after %d timed-out transactions: got %d, error %v, want 0", i+1, n, err)
		}
	}
}

// Test_TransactionTimeout_HooksRetained tests that configured hooks remain in
// place if a transaction times out, since the hooks are installed on every
// connection opened, including any replacement.
// See Test_TransactionTimeout_AutoCheckpointDisabled for why the test
// repeatedly times out transactions.
func Test_TransactionTimeout_HooksRetained(t *testing.T) {
	var commits int
	cfg := NewConfig(ConnConfig{
		CommitHook: func(*sqlite3.SQLiteConn) bool {
			commits++
			return true
		},
	}, true)
	path := mustTempPath()
	defer fsutil.Remove(path)
	db, err := OpenWithConfig(path, cfg)
	if err != nil {
		t.Fatalf("failed to open database: %s", err)
	}
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	req := timeoutTransactionRequest()
	for i := 0; i < 5000; i++ {
		db.Execute(req, false)
		commits = 0
		mustExecute(db, "INSERT INTO foo VALUES (NULL)")
		if commits != 1 {
			t.Fatalf("commit hook calls after %d timed-out transactions: got %d, want 1", i+1, commits)
		}
	}
}

// Test_AttachAndVacuumInto checks that no connection can attach a database
// file, nor write the database out to one with VACUUM INTO, however the
// filename is supplied, and that a plain VACUUM still works.
//
// Each statement is run against the writer, as an execute and as a unified
// request, and against a reader, as a query. SQLite considers ATTACH a
// read-only statement, so a reader's mode alone does not stop it.
func Test_AttachAndVacuumInto(t *testing.T) {
	const (
		// ATTACH of a file is refused when the statement is prepared.
		notAuthorized = "not authorized"

		// VACUUM INTO is refused when it runs and goes to attach its
		// output file.
		authDenied = "authorization denied"

		// A reader cannot attach anything at all, not even the temporary
		// database a VACUUM needs.
		attachLimit = "too many attached databases - max 0"
	)

	// existing is a database a statement might try to read from, and
	// target is a path a statement might try to create a database at.
	other, existing := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(existing)
	mustExecute(other, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
	mustExecute(other, "INSERT INTO foo VALUES (1)")
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target.db")

	text := func(s string) []*command.Parameter {
		return []*command.Parameter{{Value: &command.Parameter_S{S: s}}}
	}

	tests := []struct {
		name   string
		sql    string
		params []*command.Parameter
		writer string // Expected error from the writer, empty for none.
		reader string // Expected error from a reader, empty for none.
	}{
		{
			name:   "attach existing file",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach existing file without DATABASE keyword",
			sql:    fmt.Sprintf("ATTACH '%s' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach existing file read-only by URI",
			sql:    fmt.Sprintf("ATTACH DATABASE 'file:%s?mode=ro' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach new file",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' AS other", target),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach new file with double-quoted name",
			sql:    fmt.Sprintf(`ATTACH DATABASE "%s" AS other`, target),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach in-memory database",
			sql:    "ATTACH DATABASE ':memory:' AS other",
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach file named by parameter",
			sql:    "ATTACH DATABASE ? AS other",
			params: text(existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			// The value of a parameter is not known when the statement
			// is prepared, so even an empty one is refused.
			name:   "attach empty filename by parameter",
			sql:    "ATTACH DATABASE ? AS other",
			params: text(""),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach file named by expression",
			sql:    fmt.Sprintf("ATTACH DATABASE '%s' || '' AS other", existing),
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			name:   "attach NULL filename",
			sql:    "ATTACH DATABASE NULL AS other",
			writer: notAuthorized,
			reader: notAuthorized,
		},
		{
			// The empty filename names a private temporary database,
			// not a file a statement can choose. It is what a VACUUM
			// attaches, so it cannot be refused on the writer.
			name:   "attach temporary database",
			sql:    "ATTACH DATABASE '' AS other",
			reader: attachLimit,
		},
		{
			name:   "vacuum",
			sql:    "VACUUM",
			reader: attachLimit,
		},
		{
			name:   "vacuum main",
			sql:    "VACUUM main",
			reader: attachLimit,
		},
		{
			name:   "vacuum into new file",
			sql:    fmt.Sprintf("VACUUM INTO '%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum main into new file",
			sql:    fmt.Sprintf("VACUUM main INTO '%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into new file by URI",
			sql:    fmt.Sprintf("VACUUM INTO 'file:%s'", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into file named by parameter",
			sql:    "VACUUM INTO ?",
			params: text(target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into file named by expression",
			sql:    fmt.Sprintf("VACUUM INTO '%s' || ''", target),
			writer: authDenied,
			reader: authDenied,
		},
		{
			name:   "vacuum into in-memory database",
			sql:    "VACUUM INTO ':memory:'",
			writer: authDenied,
			reader: authDenied,
		},
		{
			// The copy goes to a private temporary database, which is
			// then discarded, so nothing is written anywhere.
			name:   "vacuum into temporary database",
			sql:    "VACUUM INTO ''",
			reader: attachLimit,
		},
	}

	// Each way of running a statement returns the statement's error, if any.
	type runFn func(db *DB, req *command.Request) (string, error)
	execute := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Execute(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		return r[0].GetE().GetError(), nil
	}
	request := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Request(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		if e := r[0].GetE(); e != nil {
			return e.GetError(), nil
		}
		return r[0].GetQ().GetError(), nil
	}
	query := func(db *DB, req *command.Request) (string, error) {
		r, err := db.Query(req, false)
		if err != nil {
			return "", err
		}
		if len(r) != 1 {
			return "", fmt.Errorf("expected 1 result, got %d", len(r))
		}
		return r[0].GetError(), nil
	}

	for _, tt := range tests {
		for _, via := range []struct {
			name string
			run  runFn
			exp  string
		}{
			{"execute", execute, tt.writer},
			{"request", request, tt.writer},
			{"query", query, tt.reader},
		} {
			t.Run(tt.name+"/"+via.name, func(t *testing.T) {
				// Deferred calls run last-in first-out, so the database is
				// closed before any file is removed. Windows will not
				// remove a file which is still open.
				//
				// The target is removed so that a statement which gets
				// through does not fail the cases which follow it.
				db, path := mustCreateOnDiskDatabaseWAL()
				defer fsutil.Remove(path)
				defer fsutil.Remove(target)
				defer db.Close()
				mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")
				mustExecute(db, "INSERT INTO foo VALUES (1)")

				got, err := via.run(db, &command.Request{
					Statements: []*command.Statement{
						{Sql: tt.sql, Parameters: tt.params},
					},
				})
				if err != nil {
					t.Fatalf("%s: %s", tt.sql, err)
				}
				if got != via.exp {
					t.Fatalf("%s: expected error %q, got %q", tt.sql, via.exp, got)
				}

				// Whatever the outcome, no file was created and the
				// database is still there to be read.
				if fsutil.PathExists(target) {
					t.Fatalf("%s: file created at %s", tt.sql, target)
				}
				rows := mustQuery(db, "SELECT COUNT(*) FROM foo")
				if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[1]]}]`, asJSON(rows); exp != got {
					t.Fatalf("%s: expected %s, got %s", tt.sql, exp, got)
				}
			})
		}
	}
}

// Test_Readers_CannotDetach checks that a query cannot detach the main
// database, or anything else, from a reader connection. SQLite itself
// refuses to detach main and temp, and nothing else is ever attached.
func Test_Readers_CannotDetach(t *testing.T) {
	db, path := mustCreateOnDiskDatabaseWAL()
	defer fsutil.Remove(path)
	defer db.Close()
	mustExecute(db, "CREATE TABLE foo (id INTEGER PRIMARY KEY)")

	for _, tt := range []struct {
		sql string
		exp string
	}{
		{"DETACH DATABASE main", "cannot detach database main"},
		// The temp database is not opened until it is used, so SQLite
		// does not even find it.
		{"DETACH DATABASE temp", "no such database: temp"},
		{"DETACH DATABASE other", "no such database: other"},
	} {
		rows := mustQuery(db, tt.sql)
		if got := rows[0].Error; got != tt.exp {
			t.Fatalf("%s: expected error %q, got %q", tt.sql, tt.exp, got)
		}
	}

	// The main database is still there to be read.
	rows := mustQuery(db, "SELECT COUNT(*) FROM foo")
	if exp, got := `[{"columns":["COUNT(*)"],"types":["integer"],"values":[[0]]}]`, asJSON(rows); exp != got {
		t.Fatalf("after detach attempts: expected %s, got %s", exp, got)
	}
}

// timeoutTransactionRequest returns a transaction which will not complete
// before its timeout expires.
func timeoutTransactionRequest() *command.Request {
	req := &command.Request{
		Transaction: true,
		DbTimeout:   int64(20 * time.Microsecond),
		Statements:  make([]*command.Statement, 100),
	}
	for i := range req.Statements {
		req.Statements[i] = &command.Statement{Sql: "INSERT INTO foo VALUES (NULL)"}
	}
	return req
}
