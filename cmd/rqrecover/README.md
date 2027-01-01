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
parameter values. The command count covers entries after the latest snapshot.
Some may be uncommitted. A longer log alone cannot establish which survivor
has the most complete committed history.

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
statements and batches. Use the menu to see a summary of affected entries
or all SQL and text parameters. BLOBs display their sizes. A quarantine
identifies a whole batch and cannot pinpoint the failing statement within it.

If the cluster has a healthy quorum, consider replacing the affected member.

### Retry after fixing the cause

Preserve a copy of the data directory. Choose retry and confirm the failed
index, for example `retry 103`. The tool archives the marker under
`raft/quarantine-retry-*.json`, clears the clean snapshot shortcut and
leaves the Raft database unchanged. Restart normally, check readiness and
verify replay passes the failed index. Another fatal error will quarantine
the node again.

### Truncate as a last resort

**Stop all members before truncating.** Other members can replicate the
failed command back to this node. The tool changes only local history.
It does not prepare a new membership or coordinate repairs across nodes.

Choose the truncation review. If index 103 failed, the observed commit index
was 106 and the log ends at 108, typing `truncate 103-108` removes six entries.
Four are known committed. The other two may also have committed. If the
commit index is unavailable, the failed command itself is still known to
have committed. Review membership changes and database loads as well as SQL.

The proposed destination, estimated size and available space appear before
confirmation. By default the tool copies the entire directory to a private
sibling such as `~/data.1.backup-<id>/data`. Use `-backup-dir` to select
an existing writable parent outside the node, for example on another disk.
Symlinks and special files prevent backup. Preserve externally configured
database files separately. Leave working space on the original volume for
the quarantine marker and Bolt transaction.

The tool checks the backed-up Raft database checksum, reads its entries,
and compares them with the local log. It records the verified backup and
approved range in the quarantine marker before truncating in place.
After verifying the boundary, it clears the clean snapshot shortcut and
quarantine. The backup retains the original quarantine marker.

Keep old members isolated until their histories are reconciled. Restart
rqlited normally, check leadership and data, and take a fresh backup.
Reconcile lost writes, client acknowledgments and downstream effects.

### Resume an interrupted truncation

Keep the node stopped. Run `inspect` and then `remediate` on the original
directory. Leave the backup at its recorded path. If interrupted before
the intent was saved, the log is unchanged and you can start again.

For a pending truncation, the tool checks the backup and compares the
remaining entries. Review whether deletion already completed. Confirm
with the displayed range, for example `resume 103-108`. If the log already
ends at the approved boundary, the tool completes cleanup without deleting
any more entries. If verification fails, preserve both directories and
investigate. To undo a truncation, restore a verified complete backup into
an empty directory. It will still be quarantined.
