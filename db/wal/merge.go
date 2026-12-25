package wal

import (
	"fmt"
	"io"
	"os"
)

// Merge writes a single WAL to dst, preserving the frame order and commit
// markers of the input files. Each input must end at a transaction boundary
// and use the same page size.
func Merge(dst io.Writer, paths []string) error {
	if len(paths) == 0 {
		return fmt.Errorf("no WAL files to merge")
	}
	var w *Writer
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		w, err = appendWAL(dst, w, f)
		f.Close()
		if err != nil {
			return fmt.Errorf("merging %s: %w", path, err)
		}
	}
	return nil
}

// appendWAL uses the first WAL's header and keeps the same writer across
// files so all frames share its salts and one running checksum.
func appendWAL(dst io.Writer, w *Writer, f *os.File) (*Writer, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	scan, err := NewFullScanner(f)
	if err != nil {
		return nil, err
	}
	if w == nil {
		w, err = NewWriter(scan)
		if err != nil {
			return nil, err
		}
		if _, err := w.writeWALHeader(dst); err != nil {
			return nil, err
		}
	} else if scan.header.PageSize != w.rHeader.PageSize {
		return nil, fmt.Errorf("page size %d does not match first WAL page size %d", scan.header.PageSize, w.rHeader.PageSize)
	}

	// The scanner also returns EOF on a bad salt or checksum. Reject an
	// early EOF so the merge cannot silently drop part of a snapshot.
	var uncommitted bool
	frameSize := int64(scan.header.PageSize) + WALFrameHeaderSize
	for remaining := info.Size() - WALHeaderSize; remaining > 0; remaining -= frameSize {
		frame, err := scan.Next()
		if err == io.EOF {
			return nil, fmt.Errorf("invalid or incomplete WAL frame with %d bytes remaining", remaining)
		}
		if err != nil {
			return nil, err
		}
		if _, err := w.writeFrame(dst, frame); err != nil {
			return nil, err
		}
		uncommitted = frame.Commit == 0
	}
	if uncommitted {
		return nil, fmt.Errorf("WAL ends with uncommitted frames")
	}
	return w, nil
}
