package cluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"testing"

	"github.com/rqlite/rqlite/v10/cluster/proto"
	"github.com/rqlite/rqlite/v10/cluster/servicetest"
	command "github.com/rqlite/rqlite/v10/command/proto"
	pb "google.golang.org/protobuf/proto"
)

// Test_ServiceBackupTrailer checks that the client detects a store failure
// even after the store writes a complete gzip member. It covers both
// compressed and decompressed output.
func Test_ServiceBackupTrailer(t *testing.T) {
	data := []byte("this is SQLite data")
	compressed := mustGZIPCompress(data)
	for _, tc := range []struct {
		name     string
		compress bool
		fail     bool
	}{
		{"raw", true, false},
		{"decompressed", false, false},
		{"raw failure", true, true},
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
			if err := s.Open(); err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			c := NewClient(tn, longWait)
			br := backupRequestBinary(true)
			br.Compress = tc.compress
			var buf bytes.Buffer
			n, err := c.Backup(t.Context(), br, s.Addr(), nil, longWait, &buf)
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

// Test_ClientBackupTrailer checks that the client rejects bad checksums and
// truncated legacy streams. A complete legacy backup must leave the
// connection available for reuse.
func Test_ClientBackupTrailer(t *testing.T) {
	data := []byte("backup")
	compressed := mustGZIPCompress(data)
	for _, tc := range []struct {
		name     string
		trailer  bool
		compress bool
		truncate bool
	}{
		{name: "legacy server"},
		{name: "legacy server raw", compress: true},
		{name: "legacy server truncated gzip", compress: true, truncate: true},
		{name: "bad checksum", trailer: true},
		{name: "bad checksum raw", trailer: true, compress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := compressed
			if tc.truncate {
				payload = payload[:len(payload)-1]
			}
			srv := servicetest.NewService()
			srv.Handler = func(conn net.Conn) {
				cmd := readCommand(conn)
				if cmd == nil {
					return
				}
				if !cmd.SupportsCrc32CTrailer {
					t.Error("client did not advertise trailer support")
				}
				if err := marshalAndWrite(conn, &proto.CommandBackupResponse{Crc32CTrailer: tc.trailer}); err != nil {
					t.Error(err)
					return
				}
				if _, err := conn.Write(payload); err != nil {
					t.Error(err)
					return
				}
				if tc.trailer {
					if _, err := conn.Write(make([]byte, crc32.Size)); err != nil {
						t.Error(err)
					}
				}
				// A legacy server leaves the connection open for the next request.
				if tc.trailer || tc.truncate {
					conn.Close()
				}
			}
			srv.Start()
			defer srv.Close()

			c := NewClient(&simpleDialer{}, longWait)
			br := backupRequestBinary(true)
			br.Compress = tc.compress
			var buf bytes.Buffer
			n, err := c.Backup(t.Context(), br, srv.Addr(), nil, longWait, &buf)
			defer c.pools[srv.Addr()].Close()
			wantErr := tc.trailer || tc.truncate
			if (err != nil) != wantErr {
				t.Fatalf("unexpected backup result: %v", err)
			}
			want := data
			if tc.compress {
				want = payload
			}
			if n != len(want) || !bytes.Equal(buf.Bytes(), want) {
				t.Fatalf("got %d bytes %x, want %x", n, buf.Bytes(), want)
			}
			wantIdle := 1
			if wantErr {
				wantIdle = 0
			}
			if idle := c.pools[srv.Addr()].Len(); idle != wantIdle {
				t.Fatalf("got %d idle connections, want %d", idle, wantIdle)
			}
		})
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
// makes the client return the exact byte count and discard the connection,
// whether or not the server supports trailers.
func Test_ClientBackupPartialWrite(t *testing.T) {
	compressed := mustGZIPCompress([]byte("backup"))
	for _, trailer := range []bool{false, true} {
		srv := servicetest.NewService()
		srv.Handler = func(conn net.Conn) {
			if readCommand(conn) == nil {
				return
			}
			if err := marshalAndWrite(conn, &proto.CommandBackupResponse{Crc32CTrailer: trailer}); err != nil {
				t.Error(err)
				return
			}
			payload := compressed
			if trailer {
				sum := crc32.Checksum(compressed, crc32.MakeTable(crc32.Castagnoli))
				payload = binary.LittleEndian.AppendUint32(bytes.Clone(compressed), sum)
				defer conn.Close()
			}
			if _, err := conn.Write(payload); err != nil {
				t.Error(err)
			}
		}
		srv.Start()
		defer srv.Close()
		c := NewClient(&simpleDialer{}, longWait)
		br := backupRequestBinary(true)
		br.Compress = true
		n, err := c.Backup(t.Context(), br, srv.Addr(), nil, longWait, &failingBackupWriter{remaining: 3})
		if n != 3 || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("trailer %t: expected 3 bytes and a write error, got %d, %v", trailer, n, err)
		}
		if c.pools[srv.Addr()].Len() != 0 {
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
