# rqrecover

Run `rqrecover` on a **stopped** rqlite node. Pass the directory containing
`raft.db`. Disable automatic restarts first. The tool checks the local Raft
database lock. It cannot check other members or supervisors.

```sh
rqrecover inspect ~/data.1
rqrecover peers ~/data.1
rqrecover remediate ~/data.1
rqrecover -backup-dir /mnt/recovery remediate ~/data.1
```

Enter `q` at any prompt or press Enter at a confirmation prompt to cancel.
The tool never starts rqlited.

## Inspect a stopped node

`inspect` reads the Raft log, snapshot catalog, file sizes, available space,
membership and recovery markers. It makes no changes and omits SQL and
parameter values. It counts commands after the latest snapshot and lists
the indexes of any marked with `skip_apply`. Some commands may be uncommitted.
A longer log alone cannot establish which survivor has the most complete
committed history.

## Recover after permanent loss of quorum

Follow the [cluster recovery guide](https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum).
Recovery can lose committed writes and apply previously uncommitted writes.

1. Stop all remaining nodes. Back up their data directories and keep any
   excluded members offline.
2. Run `rqrecover peers ~/data.1`. Choose to recover a single voter, a subset
   of members, or all members. Recovering a single node avoids conflicts
   between surviving Raft histories.
3. Identify this node by its original ID from startup logs or the
   `-node-id` setting. For a subset, include this node in the comma-separated
   member numbers. Confirm each advertised Raft address and voting role.
   Use the Raft port, normally 4002.
4. Review the quorum, failure tolerance, excluded members and JSON. Type
   `write peers.json` to create `raft/peers.json`. The tool refuses to
   overwrite an existing file. For multiple survivors, copy the identical
   file to the same relative path on each before starting any of them.
5. Start the selected nodes with their original IDs and the listed addresses.
   Verify that rqlite renamed the file to `raft/peers.info`, elected a leader,
   and has the expected data. Take a fresh backup and join replacement nodes
   with empty data directories.

## Remediate a quarantined SQL command

Run `rqrecover remediate ~/data.1` from a private terminal. It checks
`raft/quarantine.json` against the log entry's index, term and fingerprint.
**SQL and parameters can contain sensitive data.** The preview limits long
statements and batches. Use the menu to review the failed command and later
entries, including full SQL and text parameters. BLOBs display their sizes.
The marker identifies a whole batch. It cannot pinpoint the failing statement.

If the cluster has a healthy quorum, consider replacing the affected member.

### Retry after fixing the cause

Preserve a copy of the data directory. Choose retry and confirm the failed
index, for example `retry 103`. The tool archives the marker under
`raft/quarantine-retry-*.json`, clears the clean snapshot shortcut and
leaves the Raft database unchanged. Restart normally, check readiness and
verify replay passes the failed index. Another fatal error will quarantine
the node again.

### Skip the failed batch as a last resort

**Stop all members before skipping.** The tool changes only this node.
Raft can treat entries with the same index and term as identical even when
their `skip_apply` flags differ. Keep members with different histories
isolated. The tool leaves cluster membership unchanged.

Choose option 2 to review the proposed skip. For example, if index 103
failed and the log ends at 108, type `skip 103` to set `skip_apply` on
the command at 103. Its SQL and parameters stay in the log. Replay skips
**every statement in that batch**, including any that succeeded before
the failure. Entries 104 through 108 remain unchanged and follow normal
Raft commit and replay rules.

Review later writes for dependencies on the skipped batch. They may fail
or have different effects, even if clients already received successful
responses. The tool shows which later entries were known to be committed
at failure. Entries with unknown status may also have committed.

The proposed destination, estimated size and available space appear before
confirmation. By default the tool copies the entire directory to a private
sibling such as `~/data.1.backup-<id>/data`. Use `-backup-dir` to select
an existing writable parent outside the node, for example on another disk.
Symlinks and special files prevent backup. Preserve externally configured
database files separately. Leave working space on the original volume for
the quarantine marker and Bolt transaction.

The tool checks the backed-up Raft database checksum, reads its entries,
and compares them with the local log. It records the repair and backup
location in the quarantine marker before setting `skip_apply` in place.
After reading back and verifying the marked entry, it clears the clean
snapshot shortcut and quarantine. The backup retains the original marker.

Restart normally with a version of rqlited that supports `skip_apply`.
Older binaries may execute the failed batch again. Verify leadership and
data, reconcile client acknowledgments and downstream effects, and take
a fresh backup.

### Resume an interrupted skip

Keep the node stopped. Run `inspect` and then `remediate` on the original
directory. Leave the backup at its recorded path. If interrupted before
the intent was saved, the log is unchanged and you can start again.

The tool checks every log entry against the backup. The only allowed
difference is the approved `skip_apply` change. Review whether the command
is already marked and confirm the failed index, for example `resume 103`.
If the flag is set, the tool finishes cleanup without rewriting the entry.

If verification fails, preserve both directories and investigate. To undo
a skip, restore a verified complete backup into an empty directory. It
will still be quarantined.
