package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

func (c *console) heading(title string) {
	fmt.Fprintf(c.out, "\n%s\n%s\n", title, strings.Repeat("-", 60))
}

func (c *console) field(name string, value any) {
	fmt.Fprintf(c.out, "  %-29s %v\n", name, value)
}

func size(bytes uint64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d B", bytes)
	}
	f := float64(bytes)
	for _, unit := range []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"} {
		f /= 1024
		if f < 1024 {
			return fmt.Sprintf("%.2f %s", f, unit)
		}
	}
	return fmt.Sprintf("%d B", bytes)
}

func (c *console) showNode(n *node) {
	c.heading("NODE INFORMATION")
	c.field("Data directory", n.dir)
	if n.snapshot == 0 {
		c.field("Latest snapshot", "None")
	} else {
		c.field("Latest snapshot index", n.snapshot)
	}
	if n.first == 0 {
		c.field("Raft log", "Empty")
	} else {
		c.field("First log index", n.first)
		c.field("Last log index", n.last)
	}
}

func (c *console) showQuarantine(q *incident) {
	c.heading("QUARANTINE")
	c.field("Node ID", printable(q.NodeID))
	c.field("Quarantined at", q.Time.UTC().Format(time.DateTime+" UTC"))
	c.field("rqlite version", printable(q.RqliteVersion))
	c.field("SQLite version", printable(q.SQLiteVersion))
	c.field("Error", printable(q.Error))
	if se := q.SQLiteError; se != nil {
		c.field("SQLite code", se.Code)
		c.field("Extended code", se.ExtendedCode)
		c.field("System errno", se.SystemErrno)
	}
	c.field("Failed index", q.Raft.FailedIndex)
	c.field("Failed term", q.Raft.FailedTerm)
	c.field("Last successful apply", q.Raft.LastSuccessfulApply)
	c.field("Entry fingerprint", printable(q.Raft.EntryFingerprint))
	if q.Raft.CommitIndex != 0 {
		c.field("Observed commit index", q.Raft.CommitIndex)
	} else {
		c.field("Observed commit index", "Unavailable at failure")
	}
	if q.Raft.LastLogIndex != 0 {
		c.field("Last log index at failure", q.Raft.LastLogIndex)
	}
	if q.Pending != nil {
		c.field("Interrupted skip at index", q.Raft.FailedIndex)
		c.field("Backup", q.Pending.Backup)
		fmt.Fprintln(c.out, "  Keep this node stopped. Run rqrecover remediate to verify and resume.")
	}
}

func (c *console) membership(title string, servers []raft.Server) {
	c.heading(title)
	w := tabwriter.NewWriter(c.out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "  #\tNode ID\tRaft address\tRole")
	for i, s := range servers {
		fmt.Fprintf(w, "  %d\t%s\t%s\t%s\n", i+1, printable(string(s.ID)), printable(string(s.Address)), s.Suffrage)
	}
	w.Flush()
}

// report reads local state without opening the SQLite database or starting Raft.
func (c *console) report(n *node, logs raft.LogStore) error {
	if n.last > 0 {
		var entry raft.Log
		if err := logs.GetLog(n.last, &entry); err != nil {
			return err
		}
		c.field("Last log term", entry.Term)
	}
	count := 0
	for i := n.snapshot; i < n.last; i++ {
		var entry raft.Log
		if err := logs.GetLog(i+1, &entry); err != nil {
			return fmt.Errorf("reading log index %d: %w", i+1, err)
		}
		if entry.Type == raft.LogCommand {
			count++
			var cmd proto.Command
			if err := command.Unmarshal(entry.Data, &cmd); err != nil {
				c.field("Undecodable command at index", entry.Index)
			} else if cmd.SkipApply {
				c.field("Marked skip_apply at index", entry.Index)
			}
		}
	}
	c.field("Commands after snapshot", count)
	_, err := os.Lstat(filepath.Join(n.dir, peersPath))
	switch {
	case err == nil:
		c.field("Pending peers.json", "Yes")
	case errors.Is(err, os.ErrNotExist):
		c.field("Pending peers.json", "No")
	default:
		return err
	}
	q, _, incidentErr := readIncident(n.dir)
	switch {
	case errors.Is(incidentErr, os.ErrNotExist):
		c.field("Quarantined", "No")
		incidentErr = nil
	case incidentErr != nil:
		c.field("Quarantined", "Yes (unreadable marker)")
	default:
		c.field("Quarantined", "Yes")
	}

	c.heading("STORAGE")
	for _, name := range []string{"db.sqlite", "db.sqlite-wal", "raft.db"} {
		bytes, err := fsutil.FileSizeExists(filepath.Join(n.dir, name))
		if err != nil {
			return err
		}
		c.field(name, size(uint64(bytes)))
	}
	total, err := fsutil.DirSize(n.dir)
	if err != nil {
		return err
	}
	c.field("Total data directory", size(uint64(total)))
	if free, err := availableSpace(n.dir); err == nil {
		c.field("Available space", size(free))
	} else {
		c.field("Available space", err)
	}

	if n.snapshots.Len() > 0 {
		c.heading("SNAPSHOTS")
		full := make(map[string]bool)
		for _, id := range n.snapshots.Fulls().IDs() {
			full[id] = true
		}
		fmt.Fprintf(c.out, "  %-14s %-10s %-15s %s\n", "Index", "Term", "Type", "Size")
		var sum uint64
		ids := n.snapshots.IDs()
		for i, m := range n.snapshots.RaftMetas() {
			kind := "Incremental"
			if full[ids[i]] {
				kind = "Full"
			}
			bytes, err := fsutil.DirSize(filepath.Join(n.dir, "wsnapshots", ids[i]))
			if err != nil {
				return err
			}
			sum += uint64(bytes)
			fmt.Fprintf(c.out, "  %-14d %-10d %-15s %s\n", m.Index, m.Term, kind, size(uint64(bytes)))
		}
		c.field("Total snapshots", size(sum))
	}
	servers, memberErr := n.members(logs)
	if memberErr == nil {
		c.membership("LAST KNOWN MEMBERS", servers)
	}
	if q != nil {
		c.showQuarantine(q)
	}
	return errors.Join(memberErr, incidentErr)
}
