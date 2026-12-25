package wal

import (
	"bytes"
	"io"
	"os"
	"testing"
)

// Test_Merge verifies that the merged WAL has valid checksums and preserves
// every page and transaction boundary, including repeated writes to a page.
func Test_Merge(t *testing.T) {
	paths := []string{"testdata/wal-reader/ok/wal", "testdata/compacting-scanner/commit-0/wal"}
	var buf bytes.Buffer
	if err := Merge(&buf, paths); err != nil {
		t.Fatal(err)
	}
	merged, err := NewFullScanner(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		src, err := NewFullScanner(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; ; i++ {
			expected, err := src.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := merged.Next()
			if err != nil {
				t.Fatalf("reading merged frame for %s frame %d: %v", path, i, err)
			}
			if got.Pgno != expected.Pgno || got.Commit != expected.Commit || !bytes.Equal(got.Data, expected.Data) {
				t.Fatalf("merged frame differs from %s frame %d", path, i)
			}
		}
	}
	if _, err := merged.Next(); err != io.EOF {
		t.Fatalf("expected end of merged WAL, got %v", err)
	}
}
