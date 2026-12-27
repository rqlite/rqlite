package db

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/rqlite/go-sqlite3"
)

// Unlisted PRAGMAs are denied. ReadOnly allows only the argument-free form,
// so commands such as wal_checkpoint must be absent from both lists.
// Metadata queries such as table_info need FullAccess to take a table name.
var writerPragmas = sqlite3.PragmaPolicy{
	ReadOnly: []string{
		"auto_vacuum",
		"automatic_index",
		"busy_timeout",
		"cache_size",
		"cache_spill",
		"cell_size_check",
		"checkpoint_fullfsync",
		"collation_list",
		"compile_options",
		"count_changes",
		"data_version",
		"encoding",
		"freelist_count",
		"full_column_names",
		"fullfsync",
		"function_list",
		"hard_heap_limit",
		"ignore_check_constraints",
		"journal_mode",
		"journal_size_limit",
		"legacy_alter_table",
		"locking_mode",
		"max_page_count",
		"mmap_size",
		"module_list",
		"page_count",
		"page_size",
		"pragma_list",
		"query_only",
		"read_uncommitted",
		"recursive_triggers",
		"schema_version",
		"secure_delete",
		"short_column_names",
		"soft_heap_limit",
		"synchronous",
		"temp_store",
		"threads",
		"trusted_schema",
		"wal_autocheckpoint",
	},
	FullAccess: []string{
		"analysis_limit",
		"application_id",
		"defer_foreign_keys",
		"foreign_key_check",
		"foreign_key_list",
		"foreign_keys",
		"incremental_vacuum",
		"index_info",
		"index_list",
		"index_xinfo",
		"integrity_check",
		"quick_check",
		"table_info",
		"table_list",
		"table_xinfo",
		"user_version",
	},
}

var readerPragmas = sqlite3.PragmaPolicy{
	ReadOnly: []string{
		"application_id",
		"data_version",
		"encoding",
		"foreign_keys",
		"full_column_names",
		"function_list",
		"ignore_check_constraints",
		"journal_mode",
		"module_list",
		"page_count",
		"page_size",
		"pragma_list",
		"query_only",
		"read_uncommitted",
		"recursive_triggers",
		"schema_version",
		"short_column_names",
		"synchronous",
		"user_version",
		"wal_autocheckpoint",
	},
	FullAccess: []string{
		"foreign_key_check",
		"foreign_key_list",
		"index_info",
		"index_list",
		"index_xinfo",
		"table_info",
		"table_list",
		"table_xinfo",
	},
}

// maintenancePolicy returns the smallest extension of the connection's
// policy that permits the requested PRAGMA, or nil if it is already allowed.
// Virtual tables still need their usual permissions during integrity checks.
// For example, FTS5 reads data_version.
func (c *Conn) maintenancePolicy(name string, hasArg bool) *sqlite3.PragmaPolicy {
	policy := *c.pragmaPolicy
	if i := slices.Index(policy.ReadOnly, name); i >= 0 {
		if !hasArg {
			return nil
		}
		policy.ReadOnly = slices.Delete(slices.Clone(policy.ReadOnly), i, i+1)
	} else if slices.Contains(policy.FullAccess, name) {
		return nil
	}
	if hasArg {
		policy.FullAccess = append(slices.Clip(policy.FullAccess), name)
	} else {
		policy.ReadOnly = append(slices.Clip(policy.ReadOnly), name)
	}
	return &policy
}

// internalPragma runs one rqlite maintenance PRAGMA. Neither argument may
// contain client SQL. The driver connection stays locked until the original
// policy is restored. A failed restoration discards the connection.
func (c *Conn) internalPragma(name, value string) ([]string, error) {
	var result []string
	err := c.conn.Raw(func(raw any) (retErr error) {
		conn := raw.(*sqlite3.SQLiteConn)
		if policy := c.maintenancePolicy(name, value != ""); policy != nil {
			if err := conn.RegisterPragmaAuthorizer(*policy); err != nil {
				return err
			}
			defer func() {
				if err := conn.RegisterPragmaAuthorizer(*c.pragmaPolicy); err != nil {
					retErr = errors.Join(retErr, fmt.Errorf("restore PRAGMA policy: %w", err), driver.ErrBadConn)
				}
			}()
		}
		result, retErr = runPragma(conn, name, value)
		return retErr
	})
	return result, err
}

func (p *pool) internalPragma(name, value string) ([]string, error) {
	conn, err := p.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.internalPragma(name, value)
}

// runPragma consumes and closes the result before the connection's policy changes.
func runPragma(conn *sqlite3.SQLiteConn, name, value string) (result []string, retErr error) {
	stmt := "PRAGMA " + name
	if value != "" {
		stmt += "=" + value
	}
	rows, err := conn.Query(stmt, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := rows.Close(); retErr == nil {
			retErr = err
		}
	}()
	row := make([]driver.Value, len(rows.Columns()))
	for {
		if err := rows.Next(row); err == io.EOF {
			return result, nil
		} else if err != nil {
			return nil, err
		}
		if len(row) != 1 {
			return nil, fmt.Errorf("PRAGMA %s returned %d columns, want 1", name, len(row))
		}
		result = append(result, fmt.Sprint(row[0]))
	}
}
