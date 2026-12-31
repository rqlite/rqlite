package file

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

const (
	metadataFile    = "METADATA.json"
	touchFile       = ".touch"
	timestampLayout = "20060102150405"
)

// Config represents configuration for the file storage client.
type Config struct {
	Dir  string `json:"dir"`
	Name string `json:"name"`
}

// Client represents a file storage client.
type Client struct {
	dir       string
	name      string
	metaPath  string
	timestamp bool

	now func() time.Time
}

// Options represents options for the file storage client.
type Options struct {
	Timestamp bool
}

// Metadata represents metadata stored in the metadata file.
type Metadata struct {
	ID        string `json:"id"`
	Timestamp int64  `json:"timestamp,omitempty"`
	Name      string `json:"name,omitempty"`
}

// NewClient creates a new file storage client.
func NewClient(dir, name string, opt *Options) (*Client, error) {
	// Validate and clean paths
	dir = filepath.Clean(dir)
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("directory path must be absolute: %s", dir)
	}

	// Validate file parameter for path traversal attacks and directory separators
	cleanFile := filepath.Clean(name)
	if strings.Contains(name, string(filepath.Separator)) ||
		strings.Contains(cleanFile, "..") ||
		filepath.IsAbs(cleanFile) ||
		cleanFile != name {
		return nil, fmt.Errorf("invalid file parameter: %s (must be a simple filename without path separators)", name)
	}
	if equalFoldAny(name, metadataFile, metadataFile+".tmp", touchFile) {
		return nil, fmt.Errorf("invalid file parameter: %s is reserved for internal use", name)
	}

	// Ensure the destination directory exists and is writable
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create directory %s: %w", dir, err)
	}
	touchPath := filepath.Join(dir, touchFile)
	f, err := os.OpenFile(touchPath, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to test writing to directory %s: %w", dir, err)
	}
	f.Close()
	fsutil.Remove(touchPath)

	c := &Client{
		dir:      dir,
		name:     name,
		metaPath: filepath.Join(dir, metadataFile),
	}

	if opt != nil {
		c.timestamp = opt.Timestamp
	}
	return c, nil
}

// CurrentMetadata returns the current metadata.
func (c *Client) CurrentMetadata(ctx context.Context) (*Metadata, error) {
	if !fileExists(c.metaPath) {
		return nil, nil
	}
	data, err := os.ReadFile(c.metaPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", c.metaPath, err)
	}
	var md Metadata
	if err := json.Unmarshal(data, &md); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata from file %s: %w", c.metaPath, err)
	}
	return &md, nil
}

// LatestFilePath returns the path to the most recently uploaded file.
func (c *Client) LatestFilePath(ctx context.Context) string {
	md, err := c.CurrentMetadata(ctx)
	if err != nil {
		return ""
	}
	if md == nil {
		return ""
	}
	return md.Name
}

// String returns a string representation of the client.
func (c *Client) String() string {
	return fmt.Sprintf("dir:%s, file:%s", c.dir, c.name)
}

// Upload uploads data from the reader to the file storage.
func (c *Client) Upload(ctx context.Context, reader io.Reader, id string) (retErr error) {
	filename := c.name
	if c.timestamp {
		if c.now == nil {
			c.now = func() time.Time {
				return time.Now().UTC()
			}
		}
		filename = timestampedPath(filename, c.now())
	}

	finalPath := filepath.Join(c.dir, filename)

	tmpFile, err := os.CreateTemp(c.dir, ".upload-*")
	if err != nil {
		return fmt.Errorf("failed to create temporary file in %s: %w", c.dir, err)
	}
	tmpPath := tmpFile.Name()
	tmpMetaPath := c.metaPath + ".tmp"

	// Cleanup on error
	defer func() {
		tmpFile.Close()
		if retErr != nil {
			fsutil.Remove(tmpMetaPath)
			fsutil.Remove(tmpPath)
		}
	}()

	// Write data to temporary file
	_, err = io.Copy(tmpFile, reader)
	if err != nil {
		return fmt.Errorf("failed to write to temporary file %s: %w", tmpPath, err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync temporary file %s: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temporary file %s: %w", tmpPath, err)
	}

	// Write metadata to temporary metadata file
	metadata := Metadata{
		ID:        id,
		Timestamp: time.Now().UnixMilli(),
		Name:      finalPath,
	}

	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	if err := os.WriteFile(tmpMetaPath, metadataBytes, 0644); err != nil {
		return fmt.Errorf("failed to write temporary metadata file %s: %w", tmpMetaPath, err)
	}

	if err := fsutil.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("failed to rename temporary file %s to %s: %w", tmpPath, finalPath, err)
	}

	// Do not remove finalPath if the metadata rename fails. In stable-name
	// mode it has already replaced the previous backup, so removing it would
	// leave the existing metadata pointing at a file that no longer exists.
	// Leaving it in place means a complete backup is always present.
	if err := fsutil.Rename(tmpMetaPath, c.metaPath); err != nil {
		return fmt.Errorf("failed to rename temporary metadata file %s to %s: %w", tmpMetaPath, c.metaPath, err)
	}
	return nil
}

// CurrentID returns the last backup ID in the directory, or an empty string
// if metadata or the backup file is missing, or the filename does not match.
func (c *Client) CurrentID(ctx context.Context) (string, error) {
	md, err := c.CurrentMetadata(ctx)
	if err != nil {
		return "", err
	}
	if md == nil || !c.matchesFilename(filepath.Base(md.Name)) {
		return "", nil
	}
	path := filepath.Join(c.dir, filepath.Base(md.Name))
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("failed to stat backup file %s: %w", path, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("backup path %s is a directory", path)
	}
	return md.ID, nil
}

// matchesFilename reports whether this client could have generated name.
func (c *Client) matchesFilename(name string) bool {
	if !c.timestamp {
		return name == c.name
	}
	prefix, base, ok := strings.Cut(name, "_")
	if !ok || base != c.name || len(prefix) != len(timestampLayout) {
		return false
	}
	_, err := time.Parse(timestampLayout, prefix)
	return err == nil
}

// equalFoldAny returns true if s matches any of names under Unicode case-folding.
func equalFoldAny(s string, names ...string) bool {
	for _, n := range names {
		if strings.EqualFold(s, n) {
			return true
		}
	}
	return false
}

// timestampedPath returns a new path with the given timestamp prepended.
// If path contains /, the timestamp is prepended to the last segment.
func timestampedPath(path string, t time.Time) string {
	parts := strings.Split(path, "/")
	parts[len(parts)-1] = fmt.Sprintf("%s_%s", t.Format(timestampLayout), parts[len(parts)-1])
	return strings.Join(parts, "/")
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
