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
Use only after permanent loss of quorum. Stop the remaining nodes, back up
each directory and keep excluded members offline. Recovery can lose committed
writes and apply previously uncommitted writes. Enter q at any prompt to quit.`)
	c.membership("LAST KNOWN MEMBERS", servers)
	config, err := c.selectMembers(servers)
	if err != nil {
		return err
	}
	var peers []peer
	for i := range config.Servers {
		s := &config.Servers[i]
		if err := c.editMember(s, config.Servers[:i], len(config.Servers) == 1); err != nil {
			return err
		}
		peers = append(peers, peer{string(s.ID), string(s.Address), s.Suffrage != raft.Voter})
	}
	if err := store.CheckRaftConfiguration(config); err != nil {
		return err
	}
	c.membership("PROPOSED CLUSTER", config.Servers)
	voters := 0
	selected := make(map[raft.ServerID]bool)
	for _, s := range config.Servers {
		selected[s.ID] = true
		if s.Suffrage == raft.Voter {
			voters++
		}
	}
	var excluded []string
	for _, s := range servers {
		if !selected[s.ID] {
			excluded = append(excluded, printable(string(s.ID)))
		}
	}
	quorum := voters/2 + 1
	fmt.Fprintln(c.out)
	c.field("Original members", len(servers))
	c.field("Recovered members", len(config.Servers))
	c.field("Voters", voters)
	c.field("Quorum", quorum)
	c.field("Voter failures tolerated", voters-quorum)
	if len(excluded) > 0 {
		c.field("Excluded members", strings.Join(excluded, ", "))
	}
	if voters%2 == 0 {
		fmt.Fprintln(c.out, "WARNING: An even voter count gives the same failure tolerance as one fewer voter.")
	}
	if voters == quorum {
		fmt.Fprintln(c.out, "WARNING: All voters must be online to maintain quorum.")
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
	c.heading("NEXT STEPS")
	fmt.Fprintf(c.out, "Wrote %s.\n", path)
	if len(excluded) > 0 {
		fmt.Fprintf(c.out, "Keep these old nodes offline: %s.\n", strings.Join(excluded, ", "))
	}
	if len(peers) > 1 {
		fmt.Fprintln(c.out, "Copy the identical file to raft/peers.json on every other survivor before starting any of them.")
	}
	fmt.Fprintln(c.out, "Start the selected nodes with their original IDs and the listed Raft addresses.\nCheck that raft/peers.json became raft/peers.info and a leader was elected.\nCheck the recovered data, take a fresh backup and join replacements with empty directories.")
	return nil
}

func (c *console) selectMembers(servers []raft.Server) (raft.Configuration, error) {
	var config raft.Configuration
	c.heading("RECOVERY STRATEGY")
	fmt.Fprintln(c.out, `  1. Recover this node alone (recommended)
  2. Recover a subset of members
  3. Recover all members
  4. Cancel

Recovering one node avoids conflicts between different Raft histories.
You can then join replacement nodes with empty data directories.`)
	action, err := c.choice("Strategy", 4)
	if err != nil {
		return config, err
	}
	if action == 4 {
		return config, errCancelled
	}
	local := 1
	if len(servers) > 1 {
		fmt.Fprintln(c.out, "Find the original node ID in the startup logs or the -node-id setting.")
		local, err = c.choice("Which member number is this node?", len(servers))
		if err != nil {
			return config, err
		}
	}
	fmt.Fprintf(c.out, "Local node: %q\n", servers[local-1].ID)
	selected := map[int]bool{local: true}
	if action == 2 {
		for {
			answer, err := c.ask("Surviving member numbers including %d, separated by commas: ", local)
			if err != nil {
				return config, err
			}
			selected = make(map[int]bool)
			valid := true
			for _, part := range strings.Split(answer, ",") {
				i, err := strconv.Atoi(strings.TrimSpace(part))
				if err != nil || i < 1 || i > len(servers) || selected[i] {
					valid = false
					break
				}
				selected[i] = true
			}
			if valid && selected[local] {
				break
			}
			fmt.Fprintln(c.out, "List each survivor once and include this node.")
		}
	}
	for i, s := range servers {
		if action == 3 || selected[i+1] {
			config.Servers = append(config.Servers, s)
		}
	}
	return config, nil
}

func (c *console) editMember(s *raft.Server, previous []raft.Server, single bool) error {
	for {
		addr, err := c.ask("Raft address for %q [%s]: ", s.ID, printable(string(s.Address)))
		if err != nil {
			return err
		}
		if addr == "" {
			addr = string(s.Address)
		}
		host, port, err := net.SplitHostPort(addr)
		p, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || strings.ContainsAny(host, " /\t") || net.ParseIP(host).IsUnspecified() || portErr != nil || p == 0 {
			fmt.Fprintln(c.out, "Enter a reachable Raft host:port, e.g. node1:4002.")
			continue
		}
		duplicate := false
		for _, other := range previous {
			if string(other.Address) == addr {
				duplicate = true
			}
		}
		if duplicate {
			fmt.Fprintln(c.out, "Another member already uses that address.")
			continue
		}
		s.Address = raft.ServerAddress(addr)
		break
	}
	if single {
		s.Suffrage = raft.Voter
		return nil
	}
	def := "y/N"
	if s.Suffrage == raft.Voter {
		def = "Y/n"
	}
	for {
		answer, err := c.ask("Voting member [%s]? ", def)
		if err != nil {
			return err
		}
		switch strings.ToLower(answer) {
		case "":
			return nil
		case "y", "yes":
			s.Suffrage = raft.Voter
			return nil
		case "n", "no":
			s.Suffrage = raft.Nonvoter
			return nil
		}
		fmt.Fprintln(c.out, "Enter yes or no, or press Enter for the current role.")
	}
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
	servers = raft.DecodeConfiguration(data).Servers
	if len(servers) == 0 {
		return nil, errors.New("empty membership in Raft configuration")
	}
	return servers, nil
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
