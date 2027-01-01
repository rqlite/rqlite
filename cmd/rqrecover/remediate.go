package main

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/store"
)

func (c *console) remediate(n *node, logs raft.LogStore) (*repair, error) {
	q, data, err := readIncident(n.dir)
	if err != nil {
		return nil, err
	}
	c.showQuarantine(q)
	if err := requireAbsent(filepath.Join(n.dir, peersPath)); err != nil {
		return nil, err
	}
	r := q.Raft
	p := &repair{node: n, marker: data, failure: r}
	if q.Pending != nil {
		p.target = *q.Pending
		p.resume = true
		if err := p.checkBackup(logs); err != nil {
			return nil, fmt.Errorf("cannot resume safely: %w. Keep the node stopped. Verify the backup at %s before restoring it into an empty directory", err, p.target.Backup)
		}
		c.loss(r, p.target.Last)
		if n.last < r.FailedIndex {
			fmt.Fprintln(c.out, "Deletion already completed. The retained log matches the backup.\nFinish by clearing quarantine without deleting any more entries.")
		} else {
			fmt.Fprintln(c.out, "Deletion has not occurred. Resume using the existing verified backup.")
		}
		if err := c.confirm(fmt.Sprintf("resume %d-%d", r.FailedIndex, p.target.Last)); err != nil {
			return nil, err
		}
		return p, nil
	}
	// A retry must also have every entry needed to rebuild the prefix.
	for i := n.snapshot + 1; i != 0 && i < r.FailedIndex && i <= n.last; i++ {
		var entry raft.Log
		if err := logs.GetLog(i, &entry); err != nil {
			return nil, fmt.Errorf("reading retained index %d: %w", i, err)
		}
		if entry.Index != i {
			return nil, fmt.Errorf("unexpected index %d at retained index %d", entry.Index, i)
		}
	}
	entry, err := failedEntry(n, logs, r)
	if err != nil {
		return nil, err
	}
	kind, req, err := decodeEntry(entry)
	if err != nil {
		return nil, err
	}
	if req == nil || kind == "Query" {
		return nil, fmt.Errorf("cannot remediate entry %d: expected a SQL write command, got %s", r.FailedIndex, kind)
	}
	c.heading("FAILED COMMAND")
	fmt.Fprintln(c.out, "SQL and parameter values may contain sensitive information. Enter q to quit.")
	c.showSQL(kind, req, false)

	if servers, err := n.members(logs); err != nil || len(servers) > 1 {
		c.heading("WARNING: POSSIBLE MULTI-NODE CLUSTER")
		fmt.Fprintln(c.out, "This tool changes only this node. Other members can replicate the failed\ncommand back to it. If a healthy quorum remains, consider replacing this\nnode. Before truncating, stop all members and disable automatic restarts.")
	}

	for {
		c.heading("ACTIONS")
		fmt.Fprintln(c.out, `  1. Retry unchanged history on the next restart after fixing the cause
  2. Review a proposed truncation (last resort)
  3. List affected entries
  4. Show all affected SQL and parameters
  5. Cancel`)
		action, err := c.choice("Action", 5)
		if err != nil {
			return nil, err
		}
		switch action {
		case 1:
			return nil, c.retry(n, data, r.FailedIndex)
		case 2:
			if err := c.listEntries(logs, r, n.last, false); err != nil {
				return nil, err
			}
			c.loss(r, n.last)
			dest, err := c.prepareBackup(n.dir)
			if err != nil {
				return nil, fmt.Errorf("backup failed, log unchanged: %w", err)
			}
			if err := c.confirm(fmt.Sprintf("truncate %d-%d", r.FailedIndex, n.last)); err != nil {
				return nil, err
			}
			p.target = truncation{Backup: dest, Last: n.last}
			fmt.Fprintln(c.out, "Copying data directory...")
			if err := p.copyBackup(); err != nil {
				return nil, fmt.Errorf("backup failed, log unchanged: %w", err)
			}
			fmt.Fprintf(c.out, "Backup complete: %s\n", dest)
			if err := p.checkBackup(logs); err != nil {
				return nil, fmt.Errorf("backup verification failed, log unchanged: %w", err)
			}
			return p, nil
		case 3, 4:
			if err := c.listEntries(logs, r, n.last, action == 4); err != nil {
				return nil, err
			}
		case 5:
			return nil, errCancelled
		}
	}
}

// failedEntry verifies that the marker identifies a command after the latest snapshot.
func failedEntry(n *node, logs raft.LogStore, r store.QuarantineRaft) (*raft.Log, error) {
	if r.FailedIndex <= n.snapshot || r.FailedIndex > n.last || n.first == 0 || n.first > n.snapshot+1 {
		return nil, errors.New("failed entry is outside the replayable log or already covered by a snapshot")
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

// Applying the failed command proves it committed even when startup could
// not record a commit index. A later local entry may also have committed.
func committedThrough(r store.QuarantineRaft, last uint64) uint64 {
	return min(last, max(r.FailedIndex, r.CommitIndex))
}

func (c *console) loss(r store.QuarantineRaft, last uint64) {
	known := committedThrough(r, last)
	c.heading("PROPOSED DATA LOSS")
	c.field("Last retained index", r.FailedIndex-1)
	c.field("Discarded indexes (inclusive)", fmt.Sprintf("%d through %d", r.FailedIndex, last))
	c.field("Total entries discarded", last-r.FailedIndex+1)
	c.field("Known committed entries lost", known-r.FailedIndex+1)
	c.field("Unknown commit status", last-known)
	if known < last {
		c.field("Uncertain range", fmt.Sprintf("%d through %d", known+1, last))
	}
	fmt.Fprintln(c.out, "\nWARNING: This removes the entire failed batch and every later entry.\nClients may already have received successful responses for lost writes.")
}

// retry archives the marker on the same filesystem. The Raft database
// stays open read-only until the archive is durable.
func (c *console) retry(n *node, marker []byte, index uint64) error {
	c.heading("RETRY ORIGINAL HISTORY")
	fmt.Fprintln(c.out, "Preserve a copy of the data directory and fix the cause first. This action\narchives the marker without copying or changing the log. If replay fails\nagain on restart, the node will be quarantined again.")
	if err := c.confirm(fmt.Sprintf("retry %d", index)); err != nil {
		return err
	}
	if err := requireAbsent(filepath.Join(n.dir, peersPath)); err != nil {
		return err
	}
	path := filepath.Join(n.dir, quarantinePath)
	current, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, marker) {
		return errors.New("quarantine marker changed since inspection")
	}
	if err := discardBaseline(n.dir); err != nil {
		return err
	}
	archive := filepath.Join(n.dir, "raft", "quarantine-retry-"+rand.Text()+".json")
	if err := fsutil.Rename(path, archive); err != nil {
		return err
	}
	if err := fsutil.SyncDirParentMaybe(path); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "Quarantine archived at %s. Raft log unchanged.\nRestart rqlited normally. Check readiness and verify replay passes index %d.\n", archive, index)
	return nil
}
