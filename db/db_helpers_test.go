package db

import (
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/rqlite/rqlite/v10/command/encoding"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

func mustCreateOnDiskDatabase(t testing.TB) (*DB, string) {
	t.Helper()
	var err error
	f := mustTempFile(t)
	db, err := Open(f, false, false)
	if err != nil {
		panic("failed to open database in DELETE mode")
	}
	return db, f
}

func mustCreateOnDiskDatabaseWAL(t testing.TB) (*DB, string) {
	t.Helper()
	var err error
	f := mustTempFile(t)
	db, err := Open(f, false, true)
	if err != nil {
		panic("failed to open database in WAL mode")
	}
	return db, f
}

func mustCreateOnDiskDatabaseWALFK(t testing.TB) (*DB, string) {
	t.Helper()
	var err error
	f := mustTempFile(t)
	db, err := Open(f, true, true)
	if err != nil {
		panic("failed to open database in WAL mode")
	}
	return db, f
}

// mustSetWriterPragma configures the writer for a test independently of
// which PRAGMAs client SQL is allowed to set.
func mustSetWriterPragma(t testing.TB, db *DB, name, value string) {
	t.Helper()
	if _, err := db.writer.internalPragma(name, value); err != nil {
		t.Fatalf("setting PRAGMA %s=%s: %v", name, value, err)
	}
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
// No file will exist at the path. The path is in a directory which is removed
// when the test completes, and the test fails if that removal fails.
func mustTempPath(t testing.TB) string {
	t.Helper()
	path := mustTempFile(t)
	if err := fsutil.Remove(path); err != nil {
		panic(err.Error())
	}
	return path
}

// mustTempFile returns a path to a new, empty temporary file. The file is in
// a directory which is removed when the test completes, and the test fails if
// that removal fails, so every file in it must be closed by then.
func mustTempFile(t testing.TB) string {
	t.Helper()
	tmpfile, err := os.CreateTemp(t.TempDir(), "rqlite-db-test")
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
