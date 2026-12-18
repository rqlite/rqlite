package cluster

import (
	"bufio"
	"compress/flate"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/rqlite/rqlite/v10/internal/rsum"
)

// BackupReader reads the payload of a BACKUP_STREAM response. The caller
// must read to EOF to verify the backup and call Close when finished.
type BackupReader struct {
	r io.ReadCloser
}

// NewBackupReader reads the backup from r after the response header.
// If compressed is true, it returns the original gzip bytes. Set crc32cTrailer
// to the value advertised by the server. If the server lacks trailer support,
// r must also implement io.ByteReader to preserve data after the gzip stream.
func NewBackupReader(r io.Reader, compressed, crc32cTrailer bool) (*BackupReader, error) {
	if crc32cTrailer {
		r = newBackupTrailerReader(r)
		if compressed {
			return &BackupReader{r: io.NopCloser(r)}, nil
		}
	} else if compressed {
		pr, pw := io.Pipe()
		go forwardLegacyCompressedBackup(pw, r)
		return &BackupReader{r: pr}, nil
	}

	gz, err := newBackupGzipReader(r, crc32cTrailer)
	if err != nil {
		return nil, err
	}
	return &BackupReader{r: gz}, nil
}

// forwardLegacyCompressedBackup forwards the original gzip bytes to pw.
// Older servers send no trailer and keep the connection open, so it decodes
// the stream to find the end of the backup and discards the decoded data.
func forwardLegacyCompressedBackup(pw *io.PipeWriter, r io.Reader) {
	src, ok := r.(flate.Reader)
	if !ok {
		src = bufio.NewReader(r)
	}
	dst := bufio.NewWriter(pw)
	forwarder := &gzipByteForwarder{Reader: io.TeeReader(src, dst), src: src, dst: dst}
	gz, err := newBackupGzipReader(forwarder, false)
	if err == nil {
		_, err = io.Copy(io.Discard, gz)
		gz.Close()
	}
	if flushErr := dst.Flush(); err == nil {
		err = flushErr
	}
	pw.CloseWithError(err)
}

// gzipByteForwarder forwards exactly the bytes the gzip decoder consumes.
// It uses io.TeeReader for Read and implements ReadByte so the
// decoder can stop at the end of the backup without reading the next message.
type gzipByteForwarder struct {
	io.Reader
	src io.ByteReader
	dst io.ByteWriter
}

func (f *gzipByteForwarder) ReadByte() (byte, error) {
	b, err := f.src.ReadByte()
	if err != nil {
		return 0, err
	}
	return b, f.dst.WriteByte(b)
}

// newBackupGzipReader configures the gzip decoder to stop at the end of the
// first gzip stream for older servers, which keep the connection open.
// With a CRC-32C trailer, it reads through EOF so backupTrailerReader can
// verify the checksum. An immediate EOF is an error because even an empty
// backup must start with a gzip header.
func newBackupGzipReader(r io.Reader, crc32cTrailer bool) (*gzip.Reader, error) {
	gz, err := gzip.NewReader(r)
	if err == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	// With multistream disabled, gzip returns EOF as soon as the first
	// stream ends. Enabling it makes gzip call backupTrailerReader.Read
	// again to look for another gzip header. On that read, the reader
	// reaches EOF on the source and checks the four bytes it held back
	// against the computed CRC-32C. Skip this extra read for older servers
	// because they keep the connection open and the read would block.
	gz.Multistream(crc32cTrailer)
	return gz, nil
}

// Read returns backup bytes and reports any stream or checksum error.
func (b *BackupReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return b.r.Read(p)
}

// Close releases the reader without closing the underlying source.
func (b *BackupReader) Close() error {
	return b.r.Close()
}

// backupTrailerReader verifies a backup stream ending in a little-endian CRC-32C
// (Castagnoli) checksum. It returns only the payload to the caller.
type backupTrailerReader struct {
	r   *bufio.Reader
	crc *rsum.CRC32Reader
}

// newBackupTrailerReader returns a reader that verifies the checksum at EOF.
// The caller must read the stream to completion to detect a corrupt trailer.
func newBackupTrailerReader(r io.Reader) *backupTrailerReader {
	br := bufio.NewReaderSize(r, 32*1024)
	return &backupTrailerReader{r: br, crc: rsum.NewCRC32Reader(br)}
}

// Read holds back the final four bytes so they never enter the checksum.
func (c *backupTrailerReader) Read(p []byte) (int, error) {
	tail, err := c.r.Peek(crc32.Size + 1)
	if err == io.EOF {
		if len(tail) < crc32.Size {
			return 0, io.ErrUnexpectedEOF
		}
		if got, want := c.crc.Sum32(), binary.LittleEndian.Uint32(tail); got != want {
			return 0, fmt.Errorf("backup CRC-32C checksum mismatch: got %08x, expected %08x", got, want)
		}
		return 0, io.EOF
	}
	if err != nil {
		return 0, err
	}
	return c.crc.Read(p[:min(len(p), c.r.Buffered()-crc32.Size)])
}
