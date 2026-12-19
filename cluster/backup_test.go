package cluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"os"
	"strings"
	"testing"

	"github.com/rqlite/rqlite/v10/cluster/proto"
	"github.com/rqlite/rqlite/v10/cluster/servicetest"
	command "github.com/rqlite/rqlite/v10/command/proto"
	pb "google.golang.org/protobuf/proto"
)

// Test_ServiceBackupTrailer checks that two updated peers complete a
// compressed backup before the client times out (issue #3168). Both output
// modes must also detect a store failure after a complete gzip stream.
func Test_ServiceBackupTrailer(t *testing.T) {
	data := []byte("this is SQLite data")
	compressed := mustGZIPCompress(data)
	for _, tc := range []struct {
		name     string
		compress bool
		fail     bool
	}{
		{"compressed", true, false},
		{"decompressed", false, false},
		{"compressed failure", true, true},
		{"decompressed failure", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mustNewMockDatabase()
			db.backupFn = func(br *command.BackupRequest, dst io.Writer) (int, error) {
				if !br.Compress {
					t.Error("expected compressed backup on the wire")
				}
				n, err := dst.Write(compressed)
				if err == nil && tc.fail {
					err = errors.New("backup failed after writing gzip")
				}
				return n, err
			}
			tn := mustNewMockTransport()
			s := New(tn, db, nil, nil)
			// The server's idle timeout must not end the stream for us.
			s.connTimeout = 2 * longWait
			if err := s.Open(); err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			c := NewClient(tn, longWait)
			br := backupRequestBinary(true)
			br.Compress = tc.compress
			var buf bytes.Buffer
			n, err := c.Backup(t.Context(), br, s.Addr(), nil, longWait, &buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("client timed out waiting for the end of the backup: %v", err)
			}
			if (err != nil) != tc.fail || n != buf.Len() {
				t.Fatalf("Backup returned (%d, %v), wrote %d bytes, want failure %t", n, err, buf.Len(), tc.fail)
			}
			if got := c.pools[s.Addr()].Len(); got != 0 {
				t.Fatalf("expected no idle connections, got %d", got)
			}
			want := data
			if tc.compress {
				want = compressed
			}
			if !tc.fail && !bytes.Equal(buf.Bytes(), want) {
				t.Fatalf("got %x, want %x", buf.Bytes(), want)
			}
		})
	}
}

// Test_ClientBackupLegacyServer downloads a backup from an older server
// that ignores the trailer flag, sends only gzip and stays open for reuse.
func Test_ClientBackupLegacyServer(t *testing.T) {
	data := []byte("backup")
	payload := mustGZIPCompress(data)
	srv := servicetest.NewService()
	srv.Handler = func(conn net.Conn) {
		cmd := readCommand(conn)
		if cmd == nil {
			return
		}
		if !cmd.SupportsCrc32CTrailer {
			t.Error("client did not advertise trailer support")
		}
		if err := marshalAndWrite(conn, &proto.CommandBackupResponse{}); err != nil {
			t.Error(err)
			return
		}
		if _, err := conn.Write(payload); err != nil {
			t.Error(err)
		}
	}
	srv.Start()
	defer srv.Close()

	c := NewClient(&simpleDialer{}, longWait)
	var buf bytes.Buffer
	n, err := c.Backup(t.Context(), backupRequestBinary(true), srv.Addr(), nil, longWait, &buf)
	if err != nil {
		t.Fatal(err)
	}
	defer c.pools[srv.Addr()].Close()
	if n != len(data) || !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("got %d bytes %q, want %q", n, buf.Bytes(), data)
	}
	if idle := c.pools[srv.Addr()].Len(); idle != 1 {
		t.Fatalf("got %d idle connections, want 1", idle)
	}
}

// Test_ClientBackupBadChecksum checks that the client reports a corrupt
// CRC-32C trailer even after delivering the full backup in either format.
func Test_ClientBackupBadChecksum(t *testing.T) {
	data := []byte("backup")
	compressed := mustGZIPCompress(data)
	stream := withBackupCRC(compressed)
	corruptedStream := corruptBackupCRC(stream)
	srv := servicetest.NewService()
	srv.Handler = func(conn net.Conn) {
		defer conn.Close()
		if readCommand(conn) == nil {
			return
		}
		if err := marshalAndWrite(conn, &proto.CommandBackupResponse{Crc32CTrailer: true, CloseConnection: true}); err != nil {
			t.Error(err)
			return
		}
		if _, err := conn.Write(corruptedStream); err != nil {
			t.Error(err)
		}
	}
	srv.Start()
	defer srv.Close()

	c := NewClient(&simpleDialer{}, longWait)
	for _, compress := range []bool{false, true} {
		br := backupRequestBinary(true)
		br.Compress = compress
		var buf bytes.Buffer
		n, err := c.Backup(t.Context(), br, srv.Addr(), nil, longWait, &buf)
		if err == nil || !strings.Contains(err.Error(), "CRC-32C checksum mismatch") {
			t.Fatalf("compressed=%t: expected a checksum error, got %v", compress, err)
		}
		want := data
		if compress {
			want = compressed
		}
		if n != len(want) || !bytes.Equal(buf.Bytes(), want) {
			t.Fatalf("got %d bytes %x, want %x", n, buf.Bytes(), want)
		}
		if idle := c.pools[srv.Addr()].Len(); idle != 0 {
			t.Fatalf("got %d idle connections, want 0", idle)
		}
	}
}

type failingBackupWriter struct{ remaining int }

func (w *failingBackupWriter) Write(p []byte) (int, error) {
	n := min(w.remaining, len(p))
	w.remaining -= n
	if w.remaining == 0 {
		return n, io.ErrClosedPipe
	}
	return n, nil
}

// Test_ClientBackupPartialWrite checks that a destination write failure
// returns the exact byte count and discards the connection in both output modes.
func Test_ClientBackupPartialWrite(t *testing.T) {
	payload := mustGZIPCompress([]byte("backup"))
	db := mustNewMockDatabase()
	db.backupFn = func(_ *command.BackupRequest, dst io.Writer) (int, error) {
		return dst.Write(payload)
	}
	tn := mustNewMockTransport()
	s := New(tn, db, nil, nil)
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	c := NewClient(tn, longWait)
	for _, compress := range []bool{false, true} {
		br := backupRequestBinary(true)
		br.Compress = compress
		n, err := c.Backup(t.Context(), br, s.Addr(), nil, longWait, &failingBackupWriter{remaining: 3})
		if n != 3 || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("compressed=%t: expected 3 bytes and a write error, got %d, %v", compress, n, err)
		}
		if c.pools[s.Addr()].Len() != 0 {
			t.Fatal("connection with a failed write returned to pool")
		}
	}
}

// Test_ServiceBackupNegotiation checks the wire format for two requests
// on one connection. The service keeps it open after the legacy request
// and closes it after sending the negotiated CRC-32C trailer.
func Test_ServiceBackupNegotiation(t *testing.T) {
	compressed := mustGZIPCompress([]byte("backup"))
	db := mustNewMockDatabase()
	db.backupFn = func(_ *command.BackupRequest, dst io.Writer) (int, error) {
		return dst.Write(compressed)
	}
	tn := mustNewMockTransport()
	s := New(tn, db, nil, nil)
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	conn, err := tn.Dial(s.Addr(), longWait)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cmd := &proto.Command{
		Type:    proto.Command_COMMAND_TYPE_BACKUP_STREAM,
		Request: &proto.Command_BackupRequest{BackupRequest: backupRequestBinary(true)},
	}
	for _, trailer := range []bool{false, true} {
		cmd.SupportsCrc32CTrailer = trailer
		p, err := writeCommandReadResponse(conn, cmd, longWait)
		if err != nil {
			t.Fatal(err)
		}
		var resp proto.CommandBackupResponse
		if err := pb.Unmarshal(p, &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Crc32CTrailer != trailer || resp.CloseConnection != trailer || resp.Error != "" {
			t.Fatalf("unexpected response with trailer support %t: %v", trailer, &resp)
		}
		got := make([]byte, len(compressed))
		if _, err := io.ReadFull(conn, got); err != nil || !bytes.Equal(got, compressed) {
			t.Fatalf("got %x, want %x, err %v", got, compressed, err)
		}
	}
	got, err := io.ReadAll(conn)
	sum := crc32.Checksum(compressed, crc32.MakeTable(crc32.Castagnoli))
	want := binary.LittleEndian.AppendUint32(nil, sum)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("got trailer %x, want %x followed by EOF, err %v", got, want, err)
	}
}
