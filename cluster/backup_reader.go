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

// NewBackupReader reads the backup from r after the response header.
// Pass the caller's compression preference and the server's CRC-32C flag.
// Read to EOF to verify the backup, then close the reader. The caller
// retains ownership of r.
func NewBackupReader(r io.Reader, compressed, crc32cTrailer bool) (io.ReadCloser, error) {
	var reader io.ReadCloser
	var err error
	if crc32cTrailer {
		reader, err = NewCRC32BackupReader(r, compressed)
	} else {
		reader, err = NewLegacyBackupReader(r, compressed)
	}
	if err != nil {
		return nil, err
	}
	return reader, nil
}

// CRC32BackupReader verifies the CRC-32C (Castagnoli) trailer of a backup
// against the compressed bytes, regardless of the requested output format.
type CRC32BackupReader struct {
	payload backupTrailerReader
	gz      *gzip.Reader
}

// NewCRC32BackupReader reads a gzip stream followed by a four-byte,
// little-endian CRC-32C checksum and EOF. If compressed is true, the reader
// returns the original gzip bytes without decompressing them.
func NewCRC32BackupReader(r io.Reader, compressed bool) (*CRC32BackupReader, error) {
	br := bufio.NewReaderSize(r, 32*1024)
	b := &CRC32BackupReader{
		payload: backupTrailerReader{r: br, crc: rsum.NewCRC32Reader(br)},
	}
	if !compressed {
		// Keep gzip's default multistream mode. After the gzip stream ends,
		// the decoder looks for another header. That extra read lets
		// backupTrailerReader reach EOF and verify the four bytes it held back.
		gz, err := newBackupGzipReader(&b.payload)
		if err != nil {
			return nil, err
		}
		b.gz = gz
	}
	return b, nil
}

// Read returns backup bytes. A clean EOF indicates that the checksum matched.
func (b *CRC32BackupReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.gz != nil {
		return b.gz.Read(p)
	}
	return b.payload.Read(p)
}

// Close releases the decoder without closing the source or verifying unread data.
func (b *CRC32BackupReader) Close() error {
	if b.gz != nil {
		return b.gz.Close()
	}
	return nil
}

// backupTrailerReader verifies a backup stream ending in a little-endian CRC-32C
// (Castagnoli) checksum. It returns only the payload to the caller.
type backupTrailerReader struct {
	r   *bufio.Reader
	crc *rsum.CRC32Reader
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

// LegacyBackupReader reads one gzip stream from a server that sends no
// checksum trailer and keeps the source open for subsequent requests.
type LegacyBackupReader struct {
	r io.ReadCloser
}

// NewLegacyBackupReader returns the original gzip bytes if compressed is
// true and the decompressed backup otherwise. To preserve data following
// the gzip stream, r must also implement io.ByteReader.
func NewLegacyBackupReader(r io.Reader, compressed bool) (*LegacyBackupReader, error) {
	if compressed {
		pr, pw := io.Pipe()
		go forwardLegacyCompressedBackup(pw, r)
		return &LegacyBackupReader{r: pr}, nil
	}
	gz, err := newLegacyGzipReader(r)
	if err != nil {
		return nil, err
	}
	return &LegacyBackupReader{r: gz}, nil
}

// Read returns backup bytes up to the end of the first gzip stream.
func (b *LegacyBackupReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return b.r.Read(p)
}

// Close releases the pipe or decoder without closing the source.
func (b *LegacyBackupReader) Close() error {
	return b.r.Close()
}

// newLegacyGzipReader stops at the end of the first gzip stream.
func newLegacyGzipReader(r io.Reader) (*gzip.Reader, error) {
	gz, err := newBackupGzipReader(r)
	if err != nil {
		return nil, err
	}
	// Looking for another gzip header would block because older servers
	// wait for the next request instead of closing the source.
	gz.Multistream(false)
	return gz, nil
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
	gz, err := newLegacyGzipReader(forwarder)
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

// newBackupGzipReader requires a gzip header even for an empty backup.
// An immediate EOF means that the server failed before sending any data.
func newBackupGzipReader(r io.Reader) (*gzip.Reader, error) {
	gz, err := gzip.NewReader(r)
	if err == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	return gz, err
}
