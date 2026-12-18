package cluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"testing"
	"testing/iotest"
)

// Test_BackupReader checks both output formats when the client reads from
// servers with and without trailer support. Small reads exercise the case
// where the decoder consumes more bytes than the caller can accept.
func Test_BackupReader(t *testing.T) {
	data := make([]byte, 100000)
	rand.NewChaCha8([32]byte{}).Read(data)
	gzipData := mustGZIPCompress(data)
	sum := crc32.Checksum(gzipData, crc32.MakeTable(crc32.Castagnoli))
	withTrailer := binary.LittleEndian.AppendUint32(bytes.Clone(gzipData), sum)
	for _, tc := range []struct {
		name                string
		compressed, trailer bool
	}{
		{"legacy gzip", true, false},
		{"legacy plain", false, false},
		{"CRC gzip", true, true},
		{"CRC plain", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Older servers keep the connection open. Fail the test if the
			// client reads past the gzip stream while waiting for EOF.
			var src io.Reader = io.MultiReader(bytes.NewReader(gzipData), iotest.ErrReader(io.ErrClosedPipe))
			if tc.trailer {
				src = bytes.NewReader(withTrailer)
			}
			r, err := NewBackupReader(src, tc.compressed, tc.trailer)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			want := data
			if tc.compressed {
				want = gzipData
			}
			if err := iotest.TestReader(r, want); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Test_BackupReaderLegacyBoundary checks that reading a legacy backup
// leaves the next message untouched, even if the source has buffered it.
func Test_BackupReaderLegacyBoundary(t *testing.T) {
	data := []byte("backup")
	gzipData := mustGZIPCompress(data)
	next := []byte("next response")
	for _, compressed := range []bool{false, true} {
		src := bufio.NewReader(bytes.NewReader(bytes.Join([][]byte{gzipData, next}, nil)))
		r, err := NewBackupReader(src, compressed, false)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		r.Close()
		want := data
		if compressed {
			want = gzipData
		}
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("compressed=%t: got %x, want %x, err %v", compressed, got, want, err)
		}
		if rest, err := io.ReadAll(src); err != nil || !bytes.Equal(rest, next) {
			t.Fatalf("compressed=%t: remaining bytes %q, err %v", compressed, rest, err)
		}
	}
}

// Test_BackupReaderErrors checks that a short or corrupt backup never
// produces a clean EOF. It also verifies that transport errors reach
// callers requesting either gzip or plain output.
func Test_BackupReaderErrors(t *testing.T) {
	payload := mustGZIPCompress([]byte("backup"))
	sum := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	badCRC := binary.LittleEndian.AppendUint32(bytes.Clone(payload), sum^1)
	badGzip := bytes.Clone(payload)
	badGzip[len(badGzip)-1] ^= 1
	for _, tc := range []struct {
		name         string
		trailer      bool
		data         []byte
		transportErr error
	}{
		{"empty", false, nil, nil},
		{"short gzip", false, payload[:len(payload)-1], nil},
		{"invalid gzip footer", false, badGzip, nil},
		{"legacy read error", false, payload[:5], io.ErrClosedPipe},
		{"missing trailer", true, payload, nil},
		{"short trailer", true, badCRC[:len(badCRC)-1], nil},
		{"invalid trailer", true, badCRC, nil},
		{"CRC read error", true, payload, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, compressed := range []bool{false, true} {
				var src io.Reader = bytes.NewReader(tc.data)
				if tc.transportErr != nil {
					src = io.MultiReader(src, iotest.ErrReader(tc.transportErr))
				}
				r, err := NewBackupReader(src, compressed, tc.trailer)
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

// Test_BackupTrailerReader checks that the reader strips and verifies the trailer
// across read boundaries. It also checks that truncation, corruption, and
// transport errors reach the caller.
func Test_BackupTrailerReader(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 10000)
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	stream := binary.LittleEndian.AppendUint32(data, sum)
	for _, tc := range []struct {
		name string
		r    io.Reader
	}{
		{"single bytes", iotest.OneByteReader(bytes.NewReader(stream))},
		{"data with EOF", iotest.DataErrReader(bytes.NewReader(stream))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := io.ReadAll(newBackupTrailerReader(tc.r))
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d matching bytes, err %v", len(got), len(data), err)
			}
		})
	}

	for _, n := range []int{0, crc32.Size - 1, len(data), len(stream) - 1} {
		if _, err := io.Copy(io.Discard, newBackupTrailerReader(bytes.NewReader(stream[:n]))); err == nil {
			t.Fatalf("accepted truncated stream of %d bytes", n)
		}
	}
	// A matching checksum is only valid after a clean EOF.
	broken := io.MultiReader(bytes.NewReader(stream), iotest.ErrReader(io.ErrClosedPipe))
	if _, err := io.Copy(io.Discard, newBackupTrailerReader(broken)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("expected a transport error, got %v", err)
	}
	stream[0] ^= 1
	if _, err := io.Copy(io.Discard, newBackupTrailerReader(bytes.NewReader(stream))); err == nil {
		t.Fatal("accepted corrupt payload")
	}
}
