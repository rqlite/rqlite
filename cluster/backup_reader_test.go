package cluster

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/rand/v2"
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

// Test_CRC32BackupReaderErrors checks that both output modes detect a
// corrupt or missing checksum and require a clean EOF after the trailer.
func Test_CRC32BackupReaderErrors(t *testing.T) {
	payload := mustGZIPCompress([]byte("backup"))
	stream := withBackupCRC(payload)
	badCRC := bytes.Clone(stream)
	badCRC[len(badCRC)-1] ^= 1
	badPayload := bytes.Clone(stream)
	badPayload[0] ^= 1
	for _, tc := range []struct {
		name         string
		data         []byte
		transportErr error
	}{
		{"empty", nil, nil},
		{"too short", stream[:crc32.Size-1], nil},
		{"missing trailer", payload, nil},
		{"short trailer", stream[:len(stream)-1], nil},
		{"invalid trailer", badCRC, nil},
		{"corrupt payload", badPayload, nil},
		{"read error", payload, io.ErrClosedPipe},
		{"error after valid checksum", stream, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, compressed := range []bool{false, true} {
				var src io.Reader = bytes.NewReader(tc.data)
				if tc.transportErr != nil {
					src = io.MultiReader(src, iotest.ErrReader(tc.transportErr))
				}
				r, err := NewCRC32BackupReader(src, compressed)
				if err == nil {
					_, err = io.Copy(io.Discard, r)
					r.Close()
				}
				if err == nil || err == io.EOF {
					t.Fatalf("compressed=%t: accepted invalid backup", compressed)
				}
				if tc.transportErr != nil && !errors.Is(err, tc.transportErr) {
					t.Fatalf("compressed=%t: got %v, want %v", compressed, err, tc.transportErr)
				}
			}
		})
	}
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

func withBackupCRC(data []byte) []byte {
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	return binary.LittleEndian.AppendUint32(bytes.Clone(data), sum)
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
		name string
		src  io.Reader
		want error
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
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
