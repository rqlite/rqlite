package cluster

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"testing"
	"testing/iotest"

	"github.com/rqlite/rqlite/v10/cluster/proto"
	"github.com/rqlite/rqlite/v10/cluster/servicetest"
	command "github.com/rqlite/rqlite/v10/command/proto"
	pb "google.golang.org/protobuf/proto"
)

// Test_BackupReader checks that the reader strips and verifies the trailer
// across read boundaries. It also checks that truncation, corruption, and
// transport errors reach the caller.
func Test_BackupReader(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 10000)
	sum := sha256.Sum256(data)
	stream := append(data, sum[:]...)
	for _, tc := range []struct {
		name string
		r    io.Reader
	}{
		{"single bytes", iotest.OneByteReader(bytes.NewReader(stream))},
		{"data with EOF", iotest.DataErrReader(bytes.NewReader(stream))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := io.ReadAll(newBackupReader(tc.r))
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d matching bytes, err %v", len(got), len(data), err)
			}
		})
	}

	for _, n := range []int{0, sha256.Size - 1, len(data), len(stream) - 1} {
		if _, err := io.Copy(io.Discard, newBackupReader(bytes.NewReader(stream[:n]))); err == nil {
			t.Fatalf("accepted truncated stream of %d bytes", n)
		}
	}
	// A matching digest is only valid after a clean EOF.
	broken := io.MultiReader(bytes.NewReader(stream), iotest.ErrReader(io.ErrClosedPipe))
	if _, err := io.Copy(io.Discard, newBackupReader(broken)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("expected a transport error, got %v", err)
	}
	stream[0] ^= 1
	if _, err := io.Copy(io.Discard, newBackupReader(bytes.NewReader(stream))); err == nil {
		t.Fatal("accepted corrupt payload")
	}
}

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

// Test_ClientBackupTrailer checks that the client rejects bad digests and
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
		{name: "bad digest", trailer: true},
		{name: "bad digest raw", trailer: true, compress: true},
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
				if !cmd.SupportsSha256Trailer {
					t.Error("client did not advertise trailer support")
				}
				if err := marshalAndWrite(conn, &proto.CommandBackupResponse{Sha256Trailer: tc.trailer}); err != nil {
					t.Error(err)
					return
				}
				if _, err := conn.Write(payload); err != nil {
					t.Error(err)
					return
				}
				if tc.trailer {
					if _, err := conn.Write(make([]byte, sha256.Size)); err != nil {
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
			if err := marshalAndWrite(conn, &proto.CommandBackupResponse{Sha256Trailer: trailer}); err != nil {
				t.Error(err)
				return
			}
			payload := compressed
			if trailer {
				sum := sha256.Sum256(compressed)
				payload = append(bytes.Clone(compressed), sum[:]...)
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
// and closes it after sending the negotiated SHA-256 trailer.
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
		cmd.SupportsSha256Trailer = trailer
		p, err := writeCommandReadResponse(conn, cmd, longWait)
		if err != nil {
			t.Fatal(err)
		}
		var resp proto.CommandBackupResponse
		if err := pb.Unmarshal(p, &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Sha256Trailer != trailer || resp.CloseConnection != trailer || resp.Error != "" {
			t.Fatalf("unexpected response with trailer support %t: %v", trailer, &resp)
		}
		got := make([]byte, len(compressed))
		if _, err := io.ReadFull(conn, got); err != nil || !bytes.Equal(got, compressed) {
			t.Fatalf("got %x, want %x, err %v", got, compressed, err)
		}
	}
	got, err := io.ReadAll(conn)
	want := sha256.Sum256(compressed)
	if err != nil || !bytes.Equal(got, want[:]) {
		t.Fatalf("got trailer %x, want %x followed by EOF, err %v", got, want, err)
	}
}
