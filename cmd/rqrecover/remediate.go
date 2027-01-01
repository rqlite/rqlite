package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/store"
	"google.golang.org/protobuf/encoding/protojson"
)

type repair struct {
	node    *node
	marker  []byte
	failure store.QuarantineRaft
	backup  string
}

func (c *console) remediate(n *node, logs raft.LogStore) (*repair, error) {
	data, err := os.ReadFile(filepath.Join(n.dir, quarantinePath))
	if err != nil {
		return nil, fmt.Errorf("reading quarantine marker: %w", err)
	}
	var q store.Quarantine
	if err := json.Unmarshal(data, &q); err != nil {
		return nil, fmt.Errorf("invalid quarantine marker: %w", err)
	}
	r := q.Raft
	if q.Version != 1 || q.NodeID == "" || r.FailedIndex == 0 || r.FailedTerm == 0 || r.LastSuccessfulApply >= r.FailedIndex || r.EntryFingerprint == "" {
		return nil, errors.New("unsupported or incomplete quarantine marker")
	}
	fmt.Fprintf(c.out, "\nNode %q quarantined at %s (rqlite %s, SQLite %s)\nError: %q\n",
		q.NodeID, q.Time, q.RqliteVersion, q.SQLiteVersion, q.Error)
	if se := q.SQLiteError; se != nil {
		fmt.Fprintf(c.out, "SQLite code %d, extended code %d, system errno %d\n", se.Code, se.ExtendedCode, se.SystemErrno)
	}
	fmt.Fprintf(c.out, "Failed index: %d, term: %d\nLast successful apply: %d\n", r.FailedIndex, r.FailedTerm, r.LastSuccessfulApply)
	if r.CommitIndex != 0 {
		fmt.Fprintf(c.out, "Observed commit index: %d\n", r.CommitIndex)
	}
	if r.LastLogIndex != 0 {
		fmt.Fprintf(c.out, "Last log index at failure: %d\n", r.LastLogIndex)
	}
	plan := &repair{node: n, marker: data, failure: r}
	entry, err := plan.verify(logs)
	if err != nil {
		return nil, err
	}
	if err := showSQL(c.out, entry.Data); err != nil {
		return nil, fmt.Errorf("cannot remediate entry %d: %w", r.FailedIndex, err)
	}
	fmt.Fprintln(c.out, `
If the cluster still has quorum, consider replacing this node. If the cause
can be fixed, retrying the original history avoids losing committed writes.

Last resort: stop all members and disable automatic restarts. This will
back up this data directory beside the original, then truncate the local
Raft log in place and clear quarantine. Other members can replicate the
failed command back to this node. No new membership will be configured.`)
	fmt.Fprintf(c.out, "Discard entries %d through %d inclusive, including the entire failed batch and possibly later committed writes.\n", r.FailedIndex, n.last)
	if err := c.confirm(fmt.Sprintf("truncate %d-%d", r.FailedIndex, n.last)); err != nil {
		return nil, err
	}
	plan.backup, err = backupDir(n.dir)
	if err != nil {
		return nil, fmt.Errorf("backup failed, log unchanged: %w", err)
	}
	fmt.Fprintf(c.out, "Backup: %s\n", plan.backup)
	return plan, nil
}

// verify checks that the quarantined command is still present and that
// replay can reach it from the latest snapshot without a gap.
func (p *repair) verify(logs raft.LogStore) (*raft.Log, error) {
	n, r := p.node, p.failure
	if err := requireAbsent(filepath.Join(n.dir, peersPath)); err != nil {
		return nil, err
	}
	if r.FailedIndex <= n.snapshot || r.FailedIndex > n.last || n.first > n.snapshot+1 {
		return nil, errors.New("failed entry is outside the replayable log or already covered by a snapshot")
	}
	for i := n.snapshot + 1; i < r.FailedIndex; i++ {
		var l raft.Log
		if err := logs.GetLog(i, &l); err != nil {
			return nil, fmt.Errorf("reading log index %d: %w", i, err)
		}
		if l.Index != i {
			return nil, fmt.Errorf("unexpected index %d at log index %d", l.Index, i)
		}
	}
	var entry raft.Log
	if err := logs.GetLog(r.FailedIndex, &entry); err != nil {
		return nil, err
	}
	if entry.Type != raft.LogCommand || entry.Index != r.FailedIndex || entry.Term != r.FailedTerm || store.EntryFingerprint(&entry) != r.EntryFingerprint {
		return nil, errors.New("Raft entry does not match the quarantined command's index, term and fingerprint")
	}
	return &entry, nil
}

func showSQL(out io.Writer, data []byte) error {
	var cmd proto.Command
	if err := command.Unmarshal(data, &cmd); err != nil {
		return err
	}
	var req *proto.Request
	switch cmd.Type {
	case proto.Command_COMMAND_TYPE_EXECUTE:
		var ex proto.ExecuteRequest
		if err := command.UnmarshalSubCommand(&cmd, &ex); err != nil {
			return err
		}
		req = ex.Request
	case proto.Command_COMMAND_TYPE_EXECUTE_QUERY:
		var eq proto.ExecuteQueryRequest
		if err := command.UnmarshalSubCommand(&cmd, &eq); err != nil {
			return err
		}
		req = eq.Request
	default:
		return fmt.Errorf("expected a SQL write command, got %s", cmd.Type)
	}
	if len(req.GetStatements()) == 0 {
		return errors.New("empty SQL request")
	}
	fmt.Fprintf(out, "%s, transaction: %t, statements: %d\n", cmd.Type, req.Transaction, len(req.Statements))
	for i, stmt := range req.Statements {
		fmt.Fprintf(out, "  %d) %q\n", i+1, stmt.Sql)
		for _, param := range stmt.Parameters {
			b, err := protojson.Marshal(param)
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "     %s\n", b)
		}
	}
	return nil
}

// backupDir returns a durable copy of dir under a private sibling directory.
func backupDir(dir string) (string, error) {
	if filepath.Dir(dir) == dir {
		return "", errors.New("cannot back up a filesystem root beside itself")
	}
	// CopyDir skips symlinks. Refuse incomplete backups and special files.
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !d.Type().IsRegular() {
			return fmt.Errorf("cannot back up non-regular file %s", path)
		}
		return err
	}); err != nil {
		return "", err
	}
	parent, err := os.MkdirTemp(filepath.Dir(dir), filepath.Base(dir)+".backup-")
	if err != nil {
		return "", err
	}
	dest := filepath.Join(parent, "data")
	if err := fsutil.CopyDir(dir, dest); err != nil {
		fsutil.Remove(parent)
		return "", err
	}
	return dest, fsutil.SyncDirParentMaybe(parent)
}

// apply rechecks the confirmed range under the exclusive Bolt lock.
// Quarantine remains in force until the truncated log has been verified.
func (p *repair) apply(out io.Writer) error {
	dir := p.node.dir
	logs, err := openLog(dir, false)
	if err != nil {
		return err
	}
	err = p.truncate(logs)
	if err := errors.Join(err, logs.Close()); err != nil {
		return fmt.Errorf("repair failed, keep the node stopped and check backup %s: %w", p.backup, err)
	}
	// Force a fresh restore on startup even if a clean shutdown marker survived.
	if err := fsutil.Remove(filepath.Join(dir, "clean_snapshot")); err != nil {
		return err
	}
	if err := fsutil.SyncDirMaybe(dir); err != nil {
		return err
	}
	path := filepath.Join(dir, quarantinePath)
	if err := fsutil.Remove(path); err != nil {
		return fmt.Errorf("log truncated but failed to clear quarantine: %w", err)
	}
	if err := fsutil.SyncDirParentMaybe(path); err != nil {
		return err
	}
	fmt.Fprintln(out, "Log truncated and quarantine cleared. Restart rqlited normally and verify the recovered data.")
	return nil
}

func (p *repair) truncate(logs raft.LogStore) error {
	n, err := inspect(p.node.dir, logs)
	if err != nil {
		return err
	}
	if n.first != p.node.first || n.last != p.node.last || n.snapshot != p.node.snapshot {
		return errors.New("Raft log or snapshot changed since inspection")
	}
	for _, dir := range []string{n.dir, p.backup} {
		data, err := os.ReadFile(filepath.Join(dir, quarantinePath))
		if err != nil {
			return err
		}
		if !bytes.Equal(data, p.marker) {
			return errors.New("quarantine marker changed since inspection")
		}
	}
	if _, err := p.verify(logs); err != nil {
		return err
	}
	index := p.failure.FailedIndex
	if err := logs.DeleteRange(index, n.last); err != nil {
		return err
	}
	last, err := logs.LastIndex()
	if err != nil {
		return err
	}
	if last >= index || max(last, n.snapshot) != index-1 {
		return fmt.Errorf("unexpected last log index %d after truncation at %d", last, index)
	}
	return nil
}
