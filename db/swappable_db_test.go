package db

import (
	"os"
	"testing"

	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"

	"github.com/rqlite/go-sqlite3"
)

// Test_OpenSwappable_Success tests that OpenSwappable correctly opens a database and returns
// a valid SwappableDB instance.
func Test_OpenSwappable_Success(t *testing.T) {
	path := mustTempPath(t)

	// Attempt to open a swappable database
	swappableDB, err := OpenSwappable(path, NewConfig(ConnConfig{}, false))
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()

	// Verify that the returned SwappableDB is not nil
	if swappableDB == nil {
		t.Fatalf("expected non-nil SwappableDB")
	}

	// Confirm a file was created at the specified path
	if !fsutil.FileExists(path) {
		t.Fatalf("database file not created at %s", path)
	}

	// Check the paths of the underlying database
	if swappableDB.Path() != path {
		t.Fatalf("expected swappable database path to be %s, got %s", path, swappableDB.Path())
	}
}

// Test_OpenSwappable_InvalidPath tests that OpenSwappable returns an error when provided
// with an invalid file path.
func Test_OpenSwappable_InvalidPath(t *testing.T) {
	invalidPath := "/invalid/path/to/database"

	// Attempt to open a swappable database with an invalid path
	swappableDB, err := OpenSwappable(invalidPath, NewConfig(ConnConfig{}, false))
	if err == nil {
		swappableDB.Close()
		t.Fatalf("expected an error when opening swappable database with invalid path, got nil")
	}

	// Check that no SwappableDB instance is returned
	if swappableDB != nil {
		t.Fatalf("expected nil SwappableDB instance, got non-nil")
	}
}

// Test_SwapSuccess tests that the Swap function successfully swaps the underlying database.
func Test_SwapSuccess(t *testing.T) {
	// Create a new database with content
	srcPath := mustTempPath(t)
	srcDB, err := Open(srcPath, false, false)
	if err != nil {
		t.Fatalf("failed to open source database: %s", err)
	}
	defer srcDB.Close()
	mustExecute(srcDB, "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	mustExecute(srcDB, `INSERT INTO foo(name) VALUES("test")`)

	// Create a SwappableDB with an empty database
	swappablePath := mustTempPath(t)
	swappableDB, err := OpenSwappable(swappablePath, NewConfig(ConnConfig{}, false))
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()

	// Perform the swap
	if err := srcDB.Close(); err != nil {
		t.Fatalf("failed to close source database pre-swap: %s", err)
	}
	clockName := swappableDB.db.writer.clock.Name()
	if err := swappableDB.Swap(srcPath); err != nil {
		t.Fatalf("failed to swap database: %s", err)
	}

	// Confirm the SwappableDB contains the data from the source database
	rows, err := swappableDB.QueryStringStmt("SELECT * FROM foo")
	if err != nil {
		t.Fatalf("failed to query swapped database: %s", err)
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"test"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results after swap, expected %s, got %s", exp, got)
	}

	// The clock of the database which was swapped out must be gone. If it is,
	// the name it was registered under can be registered again.
	clock, err := sqlite3.RegisterClockVFS(clockName)
	if err != nil {
		t.Fatalf("clock still registered after swap: %s", err)
	}
	if err := clock.Unregister(); err != nil {
		t.Fatalf("failed to unregister clock: %s", err)
	}

	// The files set aside during the swap must have been removed.
	if _, err := os.Stat(swappablePath + swapOldSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected old database files to be removed, got err=%s", err)
	}
}

func Test_SwapSuccess_ForeignKeys(t *testing.T) {
	// Create a new database and confirm foreign key support is enabled
	srcPath := mustTempPath(t)
	srcDB, err := Open(srcPath, false, false)
	if err != nil {
		t.Fatalf("failed to open source database: %s", err)
	}
	defer srcDB.Close()
	mustExecute(srcDB, "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	rows := mustQuery(srcDB, "PRAGMA foreign_keys")
	if exp, got := `[{"columns":["foreign_keys"],"types":["integer"],"values":[[0]]}]`, asJSON(rows); exp != got {
		t.Fatalf("expected foreign key support to be disabled, got %s", got)
	}

	// Create a SwappableDB with an empty database
	swappablePath := mustTempPath(t)
	swappableDB, err := OpenSwappable(swappablePath, NewConfig(ConnConfig{ForeignKeys: true}, false))
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()

	// Perform the swap
	if err := srcDB.Close(); err != nil {
		t.Fatalf("failed to close source database pre-swap: %s", err)
	}
	if err := swappableDB.Swap(srcPath); err != nil {
		t.Fatalf("failed to swap database: %s", err)
	}

	// Confirm the SwappableDB still has the right FK setting, checking that it's using the right configuration.
	rows, err = swappableDB.QueryStringStmt("PRAGMA foreign_keys")
	if err != nil {
		t.Fatalf("failed to query swapped database: %s", err)
	}
	if exp, got := `[{"columns":["foreign_keys"],"types":["integer"],"values":[[1]]}]`, asJSON(rows); exp != got {
		t.Fatalf("expected foreign key support to be enabled, got %s", got)
	}
}

// Test_SwapSuccess_Hooks tests that hooks configured on the writer are in place
// after a swap, since the swapped-in database is opened with the same configuration.
func Test_SwapSuccess_Hooks(t *testing.T) {
	// Create the database to be swapped in.
	srcPath := mustTempPath(t)
	srcDB, err := Open(srcPath, false, false)
	if err != nil {
		t.Fatalf("failed to open source database: %s", err)
	}
	mustExecute(srcDB, "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	if err := srcDB.Close(); err != nil {
		t.Fatalf("failed to close source database pre-swap: %s", err)
	}

	// Create a SwappableDB with an empty database, with hooks on the writer.
	var preupdates, commits int
	cfg := NewConfig(ConnConfig{}, false)
	cfg.Writer.PreUpdateHook = func(ev *proto.CDCEvent) error {
		preupdates++
		return nil
	}
	cfg.Writer.CommitHook = func(*sqlite3.SQLiteConn) bool {
		commits++
		return true
	}
	swappablePath := mustTempPath(t)
	swappableDB, err := OpenSwappable(swappablePath, cfg)
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()

	if err := swappableDB.Swap(srcPath); err != nil {
		t.Fatalf("failed to swap database: %s", err)
	}

	// Write to the swapped-in database, and confirm the hooks fired.
	preupdates, commits = 0, 0
	if _, err := swappableDB.Execute(&proto.Request{Statements: []*proto.Statement{
		{Sql: "INSERT INTO foo(name) VALUES('fiona')"},
	}}, false); err != nil {
		t.Fatalf("failed to write to swapped database: %s", err)
	}
	if preupdates != 1 || commits != 1 {
		t.Fatalf("hooks after swap: preupdates=%d, commits=%d, want 1 each", preupdates, commits)
	}
}

// Test_OpenSwappable_HooksPerRole tests that hooks configured on the writer
// fire for a write, and that hooks configured only on the readers never fire,
// because a query runs on a reader and a reader never changes the database.
func Test_OpenSwappable_HooksPerRole(t *testing.T) {
	var writerCommits, readerCommits, readerPreupdates int
	cfg := NewConfig(ConnConfig{}, true)
	cfg.Writer.CommitHook = func(*sqlite3.SQLiteConn) bool {
		writerCommits++
		return true
	}
	cfg.Readers.CommitHook = func(*sqlite3.SQLiteConn) bool {
		readerCommits++
		return true
	}
	cfg.Readers.PreUpdateHook = func(ev *proto.CDCEvent) error {
		readerPreupdates++
		return nil
	}

	path := mustTempPath(t)
	db, err := OpenSwappable(path, cfg)
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer db.Close()

	// A write goes through the writer.
	writerCommits = 0
	if _, err := db.Request(&proto.Request{Statements: []*proto.Statement{
		{Sql: "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)"},
		{Sql: "INSERT INTO foo(name) VALUES('fiona')"},
	}}, false); err != nil {
		t.Fatalf("failed to write: %s", err)
	}
	if writerCommits != 2 {
		t.Fatalf("writer commit hook fired %d times for 2 writes, want 2", writerCommits)
	}

	// A query goes through a reader, and nothing on a reader fires.
	rows, err := db.Query(&proto.Request{Statements: []*proto.Statement{
		{Sql: "SELECT name FROM foo"},
	}}, false)
	if err != nil {
		t.Fatalf("failed to query: %s", err)
	}
	if exp, got := `[{"columns":["name"],"types":["text"],"values":[["fiona"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results for query, expected %s, got %s", exp, got)
	}
	if readerCommits != 0 || readerPreupdates != 0 {
		t.Fatalf("reader hooks fired: commits=%d, preupdates=%d, want 0 each", readerCommits, readerPreupdates)
	}
	if writerCommits != 2 {
		t.Fatalf("writer commit hook fired on a query: %d, want 2", writerCommits)
	}
}

// Test_SwapInvalidSQLiteFile tests that the Swap function returns an error when provided
// with an invalid SQLite file.
func Test_SwapInvalidSQLiteFile(t *testing.T) {
	// Create a SwappableDB with an empty database
	swappablePath := mustTempPath(t)
	swappableDB, err := OpenSwappable(swappablePath, NewConfig(ConnConfig{}, false))
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()

	// Create an invalid SQLite file
	invalidSQLiteFilePath := mustTempPath(t)
	file, err := os.Create(invalidSQLiteFilePath)
	if err != nil {
		t.Fatalf("failed to create invalid SQLite file: %s", err)
	}
	if _, err := file.WriteString("not a valid SQLite file"); err != nil {
		t.Fatalf("failed to write to invalid SQLite file: %s", err)
	}
	file.Close()

	// Attempt to swap with the invalid SQLite file
	err = swappableDB.Swap(invalidSQLiteFilePath)
	if err == nil {
		t.Fatalf("expected an error when swapping with an invalid SQLite file, got nil")
	}
}

// Test_SwapFailureRestoresDatabase tests that when the new database cannot be
// opened, Swap returns an error and leaves the original database in place,
// open and usable.
func Test_SwapFailureRestoresDatabase(t *testing.T) {
	// Create a SwappableDB with some data
	swappablePath := mustTempPath(t)
	swappableDB, err := OpenSwappable(swappablePath, NewConfig(ConnConfig{}, false))
	if err != nil {
		t.Fatalf("failed to open swappable database: %s", err)
	}
	defer swappableDB.Close()
	mustExecute(swappableDB.db, "CREATE TABLE foo (id INTEGER NOT NULL PRIMARY KEY, name TEXT)")
	mustExecute(swappableDB.db, `INSERT INTO foo(name) VALUES("original")`)

	// Create a file which passes the SQLite header check, but which cannot
	// be opened as a database, such as a truncated download.
	truncatedPath := mustTempPath(t)
	if err := os.WriteFile(truncatedPath, []byte("SQLite format 3\x00truncated"), 0o644); err != nil {
		t.Fatalf("failed to write truncated file: %s", err)
	}

	if err := swappableDB.Swap(truncatedPath); err == nil {
		t.Fatalf("expected error swapping in truncated database")
	}

	// The original data must be readable, and the database writable.
	rows, err := swappableDB.QueryStringStmt("SELECT * FROM foo ORDER BY id")
	if err != nil {
		t.Fatalf("failed to query database after failed swap: %s", err)
	}
	if exp, got := `[{"columns":["id","name"],"types":["integer","text"],"values":[[1,"original"]]}]`, asJSON(rows); exp != got {
		t.Fatalf("unexpected results after failed swap, expected %s, got %s", exp, got)
	}
	mustExecute(swappableDB.db, `INSERT INTO foo(name) VALUES("after")`)

	// No files set aside by the swap may be left behind.
	if _, err := os.Stat(swappablePath + swapOldSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected no files set aside after failed swap, got err=%s", err)
	}
}
