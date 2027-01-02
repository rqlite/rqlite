// Command rqrecover guides operators through recovery of a stopped rqlite node.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/rqlite/raft-boltdb/v2"
	"github.com/rqlite/rqlite/v10/snapshot"
	"go.etcd.io/bbolt"
)

const (
	peersPath      = "raft/peers.json"
	quarantinePath = "raft/quarantine.json"
)

var errCancelled = errors.New("cancelled, no changes made")

func main() {
	var backupDir string
	flag.StringVar(&backupDir, "backup-dir", "", "Existing directory for remediation backups (default: parent of the data directory)")
	flag.Usage = func() {
		fmt.Fprint(flag.CommandLine.Output(), `Usage: rqrecover [flags] <command> <data-directory>

Run only while rqlited is stopped.

Commands:
  inspect     Show storage, snapshots, Raft membership and quarantine, read-only.
  peers       Create raft/peers.json after permanent loss of quorum.
  remediate   Inspect quarantined SQL. Retry on restart or back up the node
              and set skip_apply on the failed batch. All log entries remain.

Flags:
`)
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 2 || (flag.Arg(0) != "inspect" && flag.Arg(0) != "peers" && flag.Arg(0) != "remediate") {
		flag.Usage()
		os.Exit(2)
	}
	if backupDir != "" && flag.Arg(0) != "remediate" {
		fmt.Fprintln(os.Stderr, "-backup-dir applies only to remediate")
		os.Exit(2)
	}
	c := &console{in: bufio.NewReader(os.Stdin), out: os.Stdout, backupDir: backupDir}
	if err := c.run(flag.Arg(0), flag.Arg(1)); err == errCancelled {
		fmt.Fprintln(os.Stdout, "Operation cancelled. No changes were made.")
	} else if err != nil {
		fmt.Fprintln(os.Stderr, "rqrecover:", err)
		os.Exit(1)
	}
}

type console struct {
	in        *bufio.Reader
	out       io.Writer
	backupDir string
}

func (c *console) ask(prompt string, args ...any) (string, error) {
	if _, err := fmt.Fprintf(c.out, prompt, args...); err != nil {
		return "", err
	}
	line, err := c.in.ReadString('\n')
	if err == io.EOF || strings.EqualFold(strings.TrimSpace(line), "q") {
		return "", errCancelled
	}
	return strings.TrimSpace(line), err
}

func (c *console) confirm(action string) error {
	answer, err := c.ask("Type %q to proceed, or press Enter to cancel: ", action)
	if err != nil {
		return err
	}
	if answer != action {
		return errCancelled
	}
	return nil
}

func (c *console) choice(prompt string, count int) (int, error) {
	for {
		answer, err := c.ask("%s [Enter to cancel]: ", prompt)
		if err != nil {
			return 0, err
		}
		if answer == "" {
			return 0, errCancelled
		}
		n, err := strconv.Atoi(answer)
		if err == nil && n >= 1 && n <= count {
			return n, nil
		}
		fmt.Fprintf(c.out, "Enter a number from 1 to %d, or q to quit.\n", count)
	}
}

func (c *console) run(command, dir string) error {
	if dir == "" {
		return errors.New("missing data directory")
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	logs, err := openLog(dir, true)
	if err != nil {
		return err
	}
	var plan *repair
	n, err := inspect(dir, logs)
	if err == nil {
		c.showNode(n)
		switch command {
		case "inspect":
			err = c.report(n, logs)
		case "peers":
			err = c.peers(n, logs)
		case "remediate":
			plan, err = c.remediate(n, logs)
		default:
			err = fmt.Errorf("unknown command %q", command)
		}
	}
	if closeErr := logs.Close(); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	if err != nil || plan == nil {
		return err
	}
	return plan.apply(c.out)
}

func openLog(dir string, readOnly bool) (*raftboltdb.BoltStore, error) {
	path := filepath.Join(dir, "raft.db")
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() || fi.Size() == 0 {
		return nil, fmt.Errorf("%s is not a regular, non-empty Raft database", path)
	}
	logs, err := raftboltdb.New(raftboltdb.Options{
		Path: path,
		BoltOptions: &bbolt.Options{
			ReadOnly: readOnly,
			Timeout:  2 * time.Second,
			// Recovery must never create a new Raft database.
			OpenFile: func(name string, flags int, mode os.FileMode) (*os.File, error) {
				return os.OpenFile(name, flags&^os.O_CREATE, mode)
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("opening %s (is rqlited stopped?): %w", path, err)
	}
	return logs, nil
}

type node struct {
	dir                   string
	first, last, snapshot uint64
	config                raft.Configuration
	snapshots             snapshot.SnapshotSet
}

// inspect reads snapshot metadata without opening a snapshot store, which
// could modify the data directory during startup.
func inspect(dir string, logs raft.LogStore) (info *node, err error) {
	// A valid Bolt file without Raft's log bucket panics on FirstIndex.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid Raft storage in %s: %v", dir, r)
		}
	}()
	n := &node{dir: dir}
	if n.first, err = logs.FirstIndex(); err != nil {
		return nil, err
	}
	if n.last, err = logs.LastIndex(); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "wsnapshots")
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return n, nil
	} else if err != nil {
		return nil, err
	}
	set, err := (&snapshot.SnapshotCatalog{}).Scan(path)
	if err != nil {
		return nil, err
	}
	if set.Len() > 0 {
		if err := set.ValidateIncrementalChain(); err != nil {
			return nil, err
		}
		n.snapshots = set
		latest := set.RaftMetas()[set.Len()-1]
		n.snapshot, n.config = latest.Index, latest.Configuration
	}
	return n, nil
}

func requireAbsent(path string) error {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%s already exists, resolve it before continuing", path)
}
