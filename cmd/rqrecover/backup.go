package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/rsum"
	"github.com/rqlite/rqlite/v10/store"
)

const skipAction = "skip_apply"

// An interrupted repair keeps the startup guard in quarantine.json.
// The original marker remains in the verified backup.
type incident struct {
	store.Quarantine
	Pending *pendingRepair `json:"rqrecover,omitempty"`
}

type pendingRepair struct {
	Action string `json:"action"`
	Backup string `json:"backup"`
	Last   uint64 `json:"last_index"`
	CRC32  uint32 `json:"raft_db_crc32"`
}

type repair struct {
	node    *node
	marker  []byte
	failure store.QuarantineRaft
	target  pendingRepair
	resume  bool
}

func readIncident(dir string) (*incident, []byte, error) {
	path := filepath.Join(dir, quarantinePath)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("reading quarantine marker: %w", err)
	}
	var q incident
	if err := json.Unmarshal(data, &q); err != nil {
		return nil, nil, fmt.Errorf("invalid quarantine marker: %w", err)
	}
	r := q.Raft
	if q.Version != 1 || q.NodeID == "" || r.FailedIndex == 0 || r.FailedTerm == 0 || r.LastSuccessfulApply >= r.FailedIndex || r.EntryFingerprint == "" {
		return nil, nil, errors.New("unsupported or incomplete quarantine marker")
	}
	if q.Pending != nil && (q.Pending.Action != skipAction || q.Pending.Last < r.FailedIndex || !filepath.IsAbs(q.Pending.Backup)) {
		return nil, nil, errors.New("unsupported or incomplete repair record, keep the node stopped")
	}
	return &q, data, nil
}

// prepareBackup estimates the copy size without creating any files.
func (c *console) prepareBackup(dir string) (string, error) {
	root := c.backupDir
	if root == "" {
		root = filepath.Dir(dir)
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	fi, err := os.Stat(root)
	if err != nil {
		return "", err
	}
	if !fi.IsDir() {
		return "", fmt.Errorf("%s is not a directory", root)
	}
	if rel, err := filepath.Rel(dir, root); err == nil && (rel == "." || filepath.IsLocal(rel)) {
		return "", errors.New("backup directory must be outside the data directory")
	}
	// CopyDir skips symlinks. Refuse incomplete backups and special files.
	var total uint64
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("cannot back up non-regular file %s", path)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += uint64(info.Size())
		return nil
	})
	if err != nil {
		return "", err
	}
	free, err := availableSpace(root)
	if err != nil {
		return "", err
	}
	dest := filepath.Join(root, filepath.Base(dir)+".backup-"+rand.Text(), "data")
	c.heading("BACKUP")
	c.field("Destination", dest)
	c.field("Estimated size", size(total))
	c.field("Available space", size(free))
	if err := checkSpace(total, free); err != nil {
		return "", err
	}
	return dest, nil
}

func checkSpace(needed, free uint64) error {
	if needed > free {
		return fmt.Errorf("insufficient space for backup (%d bytes needed, %d available), use -backup-dir on another volume", needed, free)
	}
	return nil
}

func (p *repair) copyBackup() error {
	parent := filepath.Dir(p.target.Backup)
	if err := os.Mkdir(parent, 0700); err != nil {
		return err
	}
	if err := fsutil.CopyDir(p.node.dir, p.target.Backup); err != nil {
		fsutil.Remove(parent)
		return err
	}
	if err := fsutil.SyncDirParentMaybe(parent); err != nil {
		return err
	}
	// Cover the entire original Raft database, including Bolt's stable state.
	sum, err := rsum.CRC32(filepath.Join(p.node.dir, "raft.db"))
	p.target.CRC32 = sum
	return err
}

// checkBackup returns the replacement log entry, or nil if a previous
// attempt already wrote it. Every other entry must match the backup.
func (p *repair) checkBackup(live raft.LogStore) (*raft.Log, error) {
	dir := p.target.Backup
	q, _, err := readIncident(dir)
	if err != nil {
		return nil, err
	}
	var current incident
	if err := json.Unmarshal(p.marker, &current); err != nil {
		return nil, err
	}
	if q.Pending != nil || !reflect.DeepEqual(q.Quarantine, current.Quarantine) {
		return nil, errors.New("backup quarantine does not match this incident")
	}
	logs, err := openLog(dir, true)
	if err != nil {
		return nil, err
	}
	defer logs.Close()
	sum, err := rsum.CRC32(filepath.Join(dir, "raft.db"))
	if err != nil {
		return nil, err
	}
	if sum != p.target.CRC32 {
		return nil, errors.New("backup Raft database checksum mismatch")
	}
	b, err := inspect(dir, logs)
	if err != nil {
		return nil, err
	}
	n := p.node
	if b.last != p.target.Last || b.first != n.first || b.last != n.last ||
		b.snapshot != n.snapshot || !reflect.DeepEqual(b.snapshots.RaftMetas(), n.snapshots.RaftMetas()) {
		return nil, errors.New("backup log range or snapshots do not match")
	}
	replacement, err := failedEntry(b, logs, p.failure)
	if err != nil {
		return nil, err
	}
	var cmd proto.Command
	if err := command.Unmarshal(replacement.Data, &cmd); err != nil {
		return nil, err
	}
	if cmd.SkipApply || (cmd.Type != proto.Command_COMMAND_TYPE_EXECUTE && cmd.Type != proto.Command_COMMAND_TYPE_EXECUTE_QUERY) {
		return nil, errors.New("expected an unmarked SQL write command in the backup")
	}
	cmd.SkipApply = true
	replacement.Data, err = command.Marshal(&cmd)
	if err != nil {
		return nil, err
	}
	for i := b.first; i <= b.last && i != 0; i++ {
		var original, entry raft.Log
		if err := logs.GetLog(i, &original); err != nil {
			return nil, fmt.Errorf("backup index %d: %w", i, err)
		}
		if original.Index != i {
			return nil, fmt.Errorf("invalid backup index %d", i)
		}
		if err := live.GetLog(i, &entry); err != nil {
			return nil, err
		}
		if reflect.DeepEqual(original, entry) {
			continue
		}
		if p.resume && i == p.failure.FailedIndex && reflect.DeepEqual(replacement, &entry) {
			replacement = nil
			continue
		}
		return nil, fmt.Errorf("log differs from backup at index %d", i)
	}
	return replacement, nil
}

// recordIntent atomically extends the quarantine marker before changing the
// log. A crash leaves either the original or the resumable marker.
func (p *repair) recordIntent() error {
	var q incident
	if err := json.Unmarshal(p.marker, &q); err != nil {
		return err
	}
	q.Pending = &p.target
	path := filepath.Join(p.node.dir, quarantinePath)
	f, err := os.CreateTemp(filepath.Dir(path), ".repair-*")
	if err != nil {
		return err
	}
	defer fsutil.Remove(f.Name())
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := errors.Join(enc.Encode(q), f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := fsutil.Rename(f.Name(), path); err != nil {
		return err
	}
	return fsutil.SyncDirParentMaybe(path)
}

func (p *repair) apply(out io.Writer) error {
	dir := p.node.dir
	logs, err := openLog(dir, false)
	if err != nil {
		return err
	}
	err = p.markSkipped(logs, out)
	if err := errors.Join(err, logs.Close()); err != nil {
		return fmt.Errorf("keep the node stopped, rerun remediate or restore the entire backup %s into an empty data directory: %w", p.target.Backup, err)
	}
	if err := discardBaseline(dir); err != nil {
		return fmt.Errorf("command marked skip_apply but quarantine remains, rerun remediate: %w", err)
	}
	path := filepath.Join(dir, quarantinePath)
	if err := fsutil.Remove(path); err != nil {
		return fmt.Errorf("command marked skip_apply but quarantine remains, rerun remediate: %w", err)
	}
	if err := fsutil.SyncDirParentMaybe(path); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nVerified skip_apply at index %d. Quarantine cleared.\n", p.failure.FailedIndex)
	fmt.Fprintln(out, `Keep members with different histories isolated. Restart normally with a
version of rqlited that supports skip_apply. Verify leadership and data,
check dependent writes and downstream changes, and take a fresh backup.`)
	return nil
}

// discardBaseline forces startup to rebuild SQLite without partial batch effects.
func discardBaseline(dir string) error {
	if err := fsutil.Remove(filepath.Join(dir, "clean_snapshot")); err != nil {
		return err
	}
	return fsutil.SyncDirMaybe(dir)
}

func (p *repair) markSkipped(logs raft.LogStore, out io.Writer) error {
	n, err := inspect(p.node.dir, logs)
	if err != nil {
		return err
	}
	if n.first != p.node.first || n.last != p.node.last || !reflect.DeepEqual(n.snapshots.RaftMetas(), p.node.snapshots.RaftMetas()) {
		return errors.New("Raft log or snapshot changed since inspection")
	}
	if err := requireAbsent(filepath.Join(n.dir, peersPath)); err != nil {
		return err
	}
	data, err := os.ReadFile(filepath.Join(n.dir, quarantinePath))
	if err != nil {
		return err
	}
	if !bytes.Equal(p.marker, data) {
		return errors.New("quarantine marker changed since inspection")
	}
	replacement, err := p.checkBackup(logs)
	if err != nil {
		return fmt.Errorf("backup verification failed: %w", err)
	}
	fmt.Fprintln(out, "Backup verified against the local log.")
	if !p.resume {
		if err := p.recordIntent(); err != nil {
			return err
		}
	}
	if replacement == nil {
		return nil
	}
	if err := logs.StoreLog(replacement); err != nil {
		return err
	}
	var written raft.Log
	if err := logs.GetLog(replacement.Index, &written); err != nil {
		return err
	}
	if !reflect.DeepEqual(&written, replacement) {
		return fmt.Errorf("failed to verify skip_apply at index %d", replacement.Index)
	}
	return nil
}
