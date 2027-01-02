package main

import (
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/store"
)

// decodeEntry decodes SQL requests without expanding database load payloads.
func decodeEntry(l *raft.Log) (string, *proto.Request, error) {
	switch l.Type {
	case raft.LogConfiguration, raft.LogAddPeerDeprecated, raft.LogRemovePeerDeprecated:
		return "Membership change", nil, nil
	case raft.LogNoop:
		return "No-op", nil, nil
	case raft.LogBarrier:
		return "Barrier", nil, nil
	case raft.LogCommand:
	default:
		return fmt.Sprintf("Raft type %d", l.Type), nil, nil
	}
	var cmd proto.Command
	if err := command.Unmarshal(l.Data, &cmd); err != nil {
		return "", nil, err
	}
	if cmd.SkipApply {
		return "Already skipped", nil, nil
	}
	var kind string
	var message command.Requester
	switch cmd.Type {
	case proto.Command_COMMAND_TYPE_EXECUTE:
		kind, message = "Execute", &proto.ExecuteRequest{}
	case proto.Command_COMMAND_TYPE_EXECUTE_QUERY:
		kind, message = "Execute/Query", &proto.ExecuteQueryRequest{}
	case proto.Command_COMMAND_TYPE_QUERY:
		kind, message = "Query", &proto.QueryRequest{}
	case proto.Command_COMMAND_TYPE_LOAD:
		return "Database load", nil, nil
	case proto.Command_COMMAND_TYPE_LOAD_CHUNK:
		return "Database load chunk", nil, nil
	case proto.Command_COMMAND_TYPE_NOOP:
		return "No-op", nil, nil
	case proto.Command_COMMAND_TYPE_JOIN:
		return "Membership change", nil, nil
	default:
		return fmt.Sprintf("Command type %d", cmd.Type), nil, nil
	}
	if err := command.UnmarshalSubCommand(&cmd, message); err != nil {
		return "", nil, err
	}
	req := message.GetRequest()
	if len(req.GetStatements()) == 0 {
		return "", nil, errors.New("empty SQL request")
	}
	return kind, req, nil
}

func (c *console) listEntries(logs raft.LogStore, r store.QuarantineRaft, last uint64, details bool) error {
	c.heading("FAILED COMMAND AND LATER LOG ENTRIES")
	if details {
		fmt.Fprintln(c.out, "SQL and parameter values may contain sensitive information.")
	}
	if !details {
		fmt.Fprintf(c.out, "  %-10s %-8s %-21s %-11s %s\n", "Index", "Term", "Type", "Statements", "Commit status")
	}
	for i := r.FailedIndex; i <= last && i != 0; i++ {
		var entry raft.Log
		if err := logs.GetLog(i, &entry); err != nil {
			return fmt.Errorf("reading index %d: %w", i, err)
		}
		kind, req, err := decodeEntry(&entry)
		if err != nil {
			kind = "Undecodable"
		}
		count := "-"
		if req != nil {
			count = fmt.Sprint(len(req.Statements))
		}
		status := "Unknown"
		if i <= committedThrough(r, last) {
			status = "Committed"
		}
		if i == r.FailedIndex {
			status += " (FAILED)"
		}
		if kind == "Membership change" || strings.HasPrefix(kind, "Database load") || err != nil {
			status += " (REVIEW)"
		}
		if details {
			fmt.Fprintf(c.out, "\n  Index %d, term %d | %s | %s\n", i, entry.Term, kind, status)
			if req != nil {
				c.showSQL(kind, req, true)
			}
		} else {
			fmt.Fprintf(c.out, "  %-10d %-8d %-21s %-11s %s\n", i, entry.Term, kind, count, status)
		}
	}
	return nil
}

func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return unicode.ReplacementChar
		}
		return r
	}, s)
}

func preview(s string, full bool) string {
	if !full && len(s) > 1024 {
		return s[:1024] + "... [truncated]"
	}
	return s
}

func (c *console) showSQL(kind string, req *proto.Request, full bool) {
	c.field("Type", kind)
	transaction := "No"
	if req.Transaction {
		transaction = "Yes"
	}
	c.field("Transaction", transaction)
	c.field("Statements", len(req.Statements))
	for i, s := range req.Statements {
		if !full && i == 10 {
			fmt.Fprintln(c.out, "  Remaining statements omitted.")
			break
		}
		fmt.Fprintf(c.out, "\n  Statement %d of %d\n", i+1, len(req.Statements))
		for _, line := range strings.Split(preview(s.Sql, full), "\n") {
			fmt.Fprintln(c.out, "    "+printable(strings.ReplaceAll(line, "\t", "    ")))
		}
		for j, v := range s.Parameters {
			if !full && j == 10 {
				fmt.Fprintln(c.out, "    Remaining parameters omitted.")
				break
			}
			name := fmt.Sprintf("?%d", j+1)
			if v.Name != "" {
				name = ":" + printable(preview(v.Name, full))
			}
			fmt.Fprintf(c.out, "    %-14s %s\n", name, parameter(v, full))
		}
	}
	if !full {
		fmt.Fprintln(c.out, "\n  Action 4 shows full SQL and text parameters. BLOBs show sizes only.")
	}
}

func parameter(p *proto.Parameter, full bool) string {
	switch v := p.Value.(type) {
	case *proto.Parameter_I:
		return fmt.Sprintf("Integer  %d", v.I)
	case *proto.Parameter_D:
		return fmt.Sprintf("Real     %g", v.D)
	case *proto.Parameter_B:
		return fmt.Sprintf("Boolean  %t", v.B)
	case *proto.Parameter_S:
		return fmt.Sprintf("Text     %q", preview(v.S, full))
	case *proto.Parameter_Y:
		return fmt.Sprintf("BLOB     %d bytes", len(v.Y))
	default:
		return "NULL"
	}
}
