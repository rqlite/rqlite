package cluster

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"strings"
	"testing"
	"testing/iotest"
)

// Test_NewBackupReader checks that the server's trailer flag selects the
// reader type and that a failed constructor returns a nil interface.
func Test_NewBackupReader(t *testing.T) {
	gzipData := mustGZIPCompress([]byte("backup"))
	for _, trailer := range []bool{false, true} {
		payload := gzipData
		if trailer {
			payload = withBackupCRC(gzipData)
		}
		r, err := NewBackupReader(bytes.NewReader(payload), false, trailer)
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
		if trailer {
			if _, ok := r.(*CRC32BackupReader); !ok {
				t.Fatalf("got %T, want *CRC32BackupReader", r)
			}
		} else if _, ok := r.(*LegacyBackupReader); !ok {
			t.Fatalf("got %T, want *LegacyBackupReader", r)
		}

		r, err = NewBackupReader(bytes.NewReader(nil), false, trailer)
		if r != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("trailer=%t: got (%T, %v), want nil and unexpected EOF", trailer, r, err)
		}
	}
}

// Test_CRC32BackupReader checks both output formats across buffer boundaries.
// The trailer covers the original gzip bytes and must never reach the caller.
func Test_CRC32BackupReader(t *testing.T) {
	data := make([]byte, 100000)
	rand.NewChaCha8([32]byte{}).Read(data)
	gzipData := mustGZIPCompress(data)
	stream := withBackupCRC(gzipData)
	for _, compressed := range []bool{false, true} {
		r, err := NewCRC32BackupReader(bytes.NewReader(stream), compressed)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		want := data
		if compressed {
			want = gzipData
		}
		if err := iotest.TestReader(r, want); err != nil {
			t.Fatalf("compressed=%t: %v", compressed, err)
		}
	}
}

// Test_CRC32BackupReaderErrors checks how each output mode reports
// incomplete streams, corrupt data and errors from the underlying reader.
func Test_CRC32BackupReaderErrors(t *testing.T) {
	t.Run("empty stream", func(t *testing.T) {
		for _, compressed := range []bool{false, true} {
			err := readCRC32Backup(bytes.NewReader(nil), compressed)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("compressed=%t: got %v, want unexpected EOF", compressed, err)
			}
		}
	})

	t.Run("stream shorter than checksum", func(t *testing.T) {
		stream := []byte{1, 2, 3}
		for _, compressed := range []bool{false, true} {
			err := readCRC32Backup(bytes.NewReader(stream), compressed)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("compressed=%t: got %v, want unexpected EOF", compressed, err)
			}
		}
	})

	t.Run("missing checksum", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		for _, compressed := range []bool{false, true} {
			err := readCRC32Backup(bytes.NewReader(payload), compressed)
			if isBackupChecksumMatch(err) {
				t.Fatalf("compressed=%t: got %v, want CRC-32C checksum mismatch", compressed, err)
			}
		}
	})

	t.Run("truncated checksum", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		stream := withBackupCRC(payload)
		truncatedStream := stream[:len(stream)-1]
		for _, compressed := range []bool{false, true} {
			err := readCRC32Backup(bytes.NewReader(truncatedStream), compressed)
			if isBackupChecksumMatch(err) {
				t.Fatalf("compressed=%t: got %v, want CRC-32C checksum mismatch", compressed, err)
			}
		}
	})

	t.Run("corrupt checksum", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		stream := withBackupCRC(payload)
		corruptedStream := corruptBackupCRC(stream)
		for _, compressed := range []bool{false, true} {
			err := readCRC32Backup(bytes.NewReader(corruptedStream), compressed)
			if isBackupChecksumMatch(err) {
				t.Fatalf("compressed=%t: got %v, want CRC-32C checksum mismatch", compressed, err)
			}
		}
	})

	t.Run("corrupt gzip header", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		stream := withBackupCRC(payload)
		stream[0] = 0 // Break the gzip signature without changing the stored CRC.

		// The decoder rejects the header before it reaches the checksum.
		err := readCRC32Backup(bytes.NewReader(stream), false)
		if !errors.Is(err, gzip.ErrHeader) {
			t.Fatalf("got %v, want invalid gzip header", err)
		}
		// Compressed passthrough detects the altered byte at EOF.
		err = readCRC32Backup(bytes.NewReader(stream), true)
		if isBackupChecksumMatch(err) {
			t.Fatalf("got %v, want CRC-32C checksum mismatch", err)
		}
	})

	t.Run("read error before checksum", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		for _, compressed := range []bool{false, true} {
			src := io.MultiReader(bytes.NewReader(payload), iotest.ErrReader(io.ErrClosedPipe))
			if err := readCRC32Backup(src, compressed); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("compressed=%t: got %v, want closed pipe", compressed, err)
			}
		}
	})

	t.Run("read error after valid checksum", func(t *testing.T) {
		payload := mustGZIPCompress([]byte("backup"))
		stream := withBackupCRC(payload)
		for _, compressed := range []bool{false, true} {
			src := io.MultiReader(bytes.NewReader(stream), iotest.ErrReader(io.ErrClosedPipe))
			if err := readCRC32Backup(src, compressed); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("compressed=%t: got %v, want closed pipe", compressed, err)
			}
		}
	})
}

// Test_CRC32BackupReaderFragmented checks that the reader strips the trailer
// even when its bytes arrive separately or the last read also returns EOF.
func Test_CRC32BackupReaderFragmented(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 10000)
	stream := withBackupCRC(data)
	for _, tc := range []struct {
		name string
		r    io.Reader
	}{
		{"single bytes", iotest.OneByteReader(bytes.NewReader(stream))},
		{"data with EOF", iotest.DataErrReader(bytes.NewReader(stream))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewCRC32BackupReader(tc.r, true)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d matching bytes, err %v", len(got), len(data), err)
			}
		})
	}
}

// Test_LegacyBackupReader checks both output formats against a complete
// gzip backup from a server that sends no CRC-32C trailer.
func Test_LegacyBackupReader(t *testing.T) {
	data := []byte("backup")
	payload := mustGZIPCompress(data)
	for _, compressed := range []bool{false, true} {
		r, err := NewLegacyBackupReader(bytes.NewReader(payload), compressed)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		want := data
		if compressed {
			want = payload
		}
		if err := iotest.TestReader(r, want); err != nil {
			t.Fatalf("compressed=%t: %v", compressed, err)
		}
	}
}

// Test_LegacyBackupReaderErrors verifies that the legacy decoder reports
// gzip validation failures and preserves errors from the underlying source.
func Test_LegacyBackupReaderErrors(t *testing.T) {
	payload := mustGZIPCompress([]byte("backup"))
	badGzip := bytes.Clone(payload)
	badGzip[len(badGzip)-1] ^= 1
	for _, tc := range []struct {
		name   string
		src    io.Reader
		errExp error
	}{
		{"empty", bytes.NewReader(nil), io.ErrUnexpectedEOF},
		{"short gzip", bytes.NewReader(payload[:len(payload)-1]), io.ErrUnexpectedEOF},
		{"invalid gzip footer", bytes.NewReader(badGzip), gzip.ErrChecksum},
		{"read error", io.MultiReader(bytes.NewReader(payload[:5]), iotest.ErrReader(io.ErrClosedPipe)), io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewLegacyBackupReader(tc.src, false)
			if err == nil {
				_, err = io.Copy(io.Discard, r)
				r.Close()
			}
			if !errors.Is(err, tc.errExp) {
				t.Fatalf("got %v, want %v", err, tc.errExp)
			}
		})
	}
}

func corruptBackupCRC(stream []byte) []byte {
	corruptedStream := bytes.Clone(stream)
	corruptedStream[len(corruptedStream)-1] ^= 1 // Flip one bit in the final checksum byte.
	return corruptedStream
}

func readCRC32Backup(src io.Reader, compressed bool) error {
	r, err := NewCRC32BackupReader(src, compressed)
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.Copy(io.Discard, r)
	return err
}

// Only an explicit CRC-32C mismatch should satisfy a corruption test.
// An unrelated error must fail the test just as a successful read would.
func isBackupChecksumMatch(err error) bool {
	return err == nil || !strings.Contains(err.Error(), "CRC-32C checksum mismatch")
}

func withBackupCRC(data []byte) []byte {
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	return binary.LittleEndian.AppendUint32(bytes.Clone(data), sum)
}
