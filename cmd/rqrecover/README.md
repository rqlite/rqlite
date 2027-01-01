# rqrecover

Run `rqrecover` on a stopped rqlite node. Pass the data directory containing
`raft.db`. Disable automatic restarts first. The tool checks the local Raft
database lock, but it cannot check other members or supervisors.

```sh
rqrecover -help
rqrecover peers ~/data.1
rqrecover remediate ~/data.1
```

Both commands display the proposed changes before asking for explicit
confirmation. Press Enter at the confirmation prompt to leave the node
unchanged.

## Recover after permanent loss of quorum

Follow the [cluster recovery guide](https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum).
Recovery can lose committed writes and apply previously uncommitted writes.

1. Stop all remaining nodes. Back up their data directories and keep any
   excluded members offline.
2. Run `rqrecover peers ~/data.1`. Identify the local member from its original
   node ID. The tool lists the most recent membership known to this node,
   which can differ from the other members' views.
3. Select just this node to recover it as a single voter, or enter the
   numbers of all surviving members separated by commas. Confirm each
   advertised Raft address and, for multiple survivors, each voting role.
   Use the Raft port, normally 4002. At least one member must vote.
4. Review the JSON and type `write peers.json`. The tool writes
   `raft/peers.json` in this data directory and refuses to overwrite an
   existing file. For multiple survivors, copy the identical file to the
   same relative path on each before starting any of them.
5. Start the selected nodes with their original IDs and the listed addresses.
   Verify that rqlite renamed the file to `raft/peers.info`, a leader was
   elected, and the expected data is present. Join replacement nodes with
   fresh data directories.

## Inspect and remediate a quarantined SQL command

Run `rqrecover remediate ~/data.1` from a private terminal. The output
includes SQL and bound parameter values, which may contain sensitive data.
The tool checks `raft/quarantine.json` against the log entry's index, term
and fingerprint before displaying the failed batch. It cannot identify
which statement in a batch caused the failure.

If the cluster has a healthy quorum, consider replacing the affected member.
Investigate whether fixing the underlying cause would allow the original
history to replay. **Truncation is a last resort.** Stop all members and
disable automatic restarts before proceeding. Other members can replicate
the failed command back to this node.

For example, if entry 103 failed and the local log ends at 108, typing
`truncate 103-108` discards the entire failed batch and every later entry,
including any acknowledged writes in that range. The tool performs these
steps in order.

1. Copy the entire data directory to a private sibling directory such as
   `~/data.1.backup-123456/data`. The parent directory must be writable and
   have space for another copy. Symlinks and special files prevent backup.
   Preserve any externally configured database files separately.
2. Recheck the quarantine marker and log under an exclusive lock. Truncate
   the local Raft log in place and verify the remaining boundary.
3. Remove the clean snapshot marker so startup rebuilds the database, then
   remove `raft/quarantine.json`. The backup retains the original marker.

Restart rqlited normally. The tool does not create a peers file, start the
server, or repair any other node. Verify the recovered data and reconcile
any lost writes or changes already delivered to downstream systems.

If repair is interrupted, keep the node stopped. Preserve the backup and
inspect the reported error before restarting. To undo a truncation, restore
the entire backup into an empty data directory. It will still be quarantined.
