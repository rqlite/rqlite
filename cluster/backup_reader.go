package cluster

import (
	"bufio"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/rqlite/rqlite/v10/internal/rsum"
)

// NewBackupReader reads the backup from r after the response header.
// Pass the caller's compression preference and the server's CRC-32C flag.
// Read to EOF, then close the reader. The caller retains ownership of r.
// Only servers that support trailers can confirm a successful backup.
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
	br := bufio.NewReader(r)
	b := &CRC32BackupReader{
		payload: backupTrailerReader{r: br, crc: rsum.NewCRC32Reader(br)},
	}
	if !compressed {
		gz, err := gzip.NewReader(&b.payload)
		if err != nil {
			if err == io.EOF {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		b.gz = gz
	}
	return b, nil
}

// Read returns backup bytes. A clean EOF indicates that the checksum matched.
func (b *CRC32BackupReader) Read(p []byte) (int, error) {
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

// LegacyBackupReader reads backups from servers without CRC-32C trailers.
type LegacyBackupReader struct {
	r io.ReadCloser
}

// NewLegacyBackupReader passes compressed bytes through until the source
// returns EOF or an error. This can time out if the server keeps the source
// open. Decompressed output stops at the end of the first gzip stream.
func NewLegacyBackupReader(r io.Reader, compressed bool) (*LegacyBackupReader, error) {
	if compressed {
		return &LegacyBackupReader{r: io.NopCloser(r)}, nil
	}
	gz, err := gzip.NewReader(r)
	if err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	// Looking for another gzip header would block while the server waits
	// for the next request.
	gz.Multistream(false)
	return &LegacyBackupReader{r: gz}, nil
}

// Read returns the original gzip bytes or the decompressed backup.
func (b *LegacyBackupReader) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

// Close releases the reader without closing the source.
func (b *LegacyBackupReader) Close() error {
	return b.r.Close()
}
