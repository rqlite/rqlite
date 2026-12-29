package db

import (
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
		"database_list",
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
		"compile_options",
		"database_list",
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
func maintenancePolicy(policy sqlite3.PragmaPolicy, name string, hasArg bool) *sqlite3.PragmaPolicy {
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
