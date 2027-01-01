package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/store"
)

type peer struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	NonVoter bool   `json:"non_voter"`
}

func (c *console) peers(n *node, logs raft.LogStore) error {
	if err := requireAbsent(filepath.Join(n.dir, quarantinePath)); err != nil {
		return fmt.Errorf("%w (see rqrecover remediate)", err)
	}
	path := filepath.Join(n.dir, peersPath)
	if err := requireAbsent(path); err != nil {
		return err
	}
	servers, err := n.members(logs)
	if err != nil {
		return err
	}
	fmt.Fprintln(c.out, `
Use only after permanent loss of quorum. Stop all remaining nodes, back up
their data directories and keep excluded nodes offline. Recovery can lose
committed writes and commit previously uncommitted entries.

Last known members:`)
	for i, s := range servers {
		fmt.Fprintf(c.out, "  %d) ID %q, Raft address %q, %s\n", i+1, s.ID, s.Address, s.Suffrage)
	}
	answer, err := c.ask("Select this node alone (recommended), or the survivors including this node.\nEnter member numbers separated by commas, or press Enter to cancel: ")
	if err != nil {
		return err
	}
	if answer == "" {
		return errCancelled
	}
	var config raft.Configuration
	for _, part := range strings.Split(answer, ",") {
		i, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || i < 1 || i > len(servers) {
			return fmt.Errorf("invalid member number %q", part)
		}
		config.Servers = append(config.Servers, servers[i-1])
	}

	var peers []peer
	for i := range config.Servers {
		s := &config.Servers[i]
		addr, err := c.ask("Raft address for %q [%q]: ", s.ID, s.Address)
		if err != nil {
			return err
		}
		if addr != "" {
			s.Address = raft.ServerAddress(addr)
		}
		host, port, err := net.SplitHostPort(string(s.Address))
		p, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || strings.ContainsAny(host, " /\t") || net.ParseIP(host).IsUnspecified() || portErr != nil || p == 0 {
			return fmt.Errorf("invalid advertised Raft address %q", s.Address)
		}
		if len(config.Servers) == 1 {
			s.Suffrage = raft.Voter
		} else {
			role, err := c.ask("Role for %q, voter or non-voter [%s]: ", s.ID, s.Suffrage)
			if err != nil {
				return err
			}
			switch strings.ToLower(role) {
			case "":
			case "voter":
				s.Suffrage = raft.Voter
			case "non-voter", "nonvoter":
				s.Suffrage = raft.Nonvoter
			default:
				return fmt.Errorf("invalid role %q", role)
			}
		}
		peers = append(peers, peer{string(s.ID), string(s.Address), s.Suffrage != raft.Voter})
	}
	if err := store.CheckRaftConfiguration(config); err != nil {
		return err
	}
	data, err := json.MarshalIndent(peers, "", "  ")
	if err != nil {
		return err
	}
	fmt.Fprintf(c.out, "\nProposed %s:\n%s\n", path, data)
	if err := c.confirm("write peers.json"); err != nil {
		return err
	}
	if err := requireAbsent(filepath.Join(n.dir, quarantinePath)); err != nil {
		return err
	}
	if err := writePeers(path, append(data, '\n')); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "Wrote %s.\n", path)
	if len(peers) > 1 {
		fmt.Fprintln(c.out, "Copy this identical file to raft/peers.json on every other survivor before starting any of them.")
	}
	fmt.Fprintln(c.out, "Start the selected nodes with their original IDs and the listed Raft addresses.\nCheck for raft/peers.info and an elected leader. Join replacements with fresh data directories.")
	return nil
}

// members returns the latest membership known locally. A snapshot supersedes
// any entries still retained in the log at or before its index.
func (n *node) members(logs raft.LogStore) ([]raft.Server, error) {
	for i := n.last; i > n.snapshot && i >= n.first; i-- {
		var entry raft.Log
		if err := logs.GetLog(i, &entry); err != nil {
			return nil, fmt.Errorf("reading log index %d: %w", i, err)
		}
		if entry.Type == raft.LogConfiguration {
			return decodeMembers(entry.Data)
		}
	}
	if len(n.config.Servers) == 0 {
		return nil, errors.New("no membership found in the snapshot or Raft log")
	}
	return n.config.Servers, nil
}

func decodeMembers(data []byte) (servers []raft.Server, err error) {
	// Raft panics on malformed configuration entries.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("invalid Raft configuration: %v", r)
		}
	}()
	return raft.DecodeConfiguration(data).Servers, nil
}

// writePeers publishes a complete peers file without replacing an existing one.
func writePeers(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.Mkdir(dir, 0755); err == nil {
		if err := fsutil.SyncDirParentMaybe(dir); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return fmt.Errorf("%s must be a directory", dir)
	}
	f, err := os.CreateTemp(dir, ".peers-*")
	if err != nil {
		return err
	}
	defer fsutil.Remove(f.Name())
	_, err = f.Write(data)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := os.Link(f.Name(), path); err != nil {
		return err
	}
	return fsutil.SyncDirParentMaybe(path)
}
