package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/db"
)

// Test_DataDirectorySize checks that the total includes files in subdirectories
// even when the SQLite database, WAL, and Raft log have not changed.
func Test_DataDirectorySize(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)

	src := s.FileMetrics()
	before, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	size, ok := before["dir_size"].(int64)
	if !ok || size <= 0 {
		t.Fatalf("expected a positive data directory size, got %v", before["dir_size"])
	}
	dir := filepath.Join(s.raftDir, "nested")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	data := []byte("additional data")
	if err := os.WriteFile(filepath.Join(dir, "file"), data, 0644); err != nil {
		t.Fatal(err)
	}
	after, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	if got, expected := after["dir_size"], size+int64(len(data)); got != expected {
		t.Fatalf("expected data directory size %d bytes after adding a nested file, got %v", expected, got)
	}
}

// Test_FileMetrics checks that the database, WAL, and Raft log gauges match
// the files on disk and that a write increases the reported WAL size.
func Test_FileMetrics(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	src := s.FileMetrics()
	if _, err := src.Read(); err != ErrNotOpen {
		t.Fatalf("expected ErrNotOpen before opening the store, got %v", err)
	}
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(true)
	if err := s.Bootstrap(NewServer(s.ID(), s.Addr(), true)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}

	before, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	mustExecute(t, s, []string{"CREATE TABLE foo (id INTEGER PRIMARY KEY)"})
	after, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	if got, expected := after["database_size"], mustFileSize(s.dbPath); got != expected {
		t.Fatalf("expected database file size %d bytes, got %v", expected, got)
	}
	if got, expected := after["wal_size"], mustFileSize(db.WALPath(s.dbPath)); got != expected {
		t.Fatalf("expected WAL file size %d bytes, got %v", expected, got)
	}
	if got, expected := after["raft_log_size"], mustFileSize(s.raftDBPath); got != expected {
		t.Fatalf("expected Raft log file size %d bytes, got %v", expected, got)
	}
	if after["wal_size"].(int64) <= before["wal_size"].(int64) {
		t.Fatalf("expected WAL to grow after CREATE TABLE, got %v bytes before and %v after", before["wal_size"], after["wal_size"])
	}
}
