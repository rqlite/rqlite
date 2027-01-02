# rqrecover - a command line tool for repairing rqlite systems

## Usage

Run the tool on a stopped node.

```sh
rqrecover -help
rqrecover [flags] <command> <data-directory>
```

- `rqrecover inspect ~/data.1` reports local state and identifies commands
  marked with `skip_apply` after the latest snapshot. Inspection is read-only.
- `rqrecover peers ~/data.1` guides the operator through
  [recovery after permanent loss of quorum](https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum)
  and writes `raft/peers.json`.
- `rqrecover remediate ~/data.1` verifies the quarantine marker against the
  failed Raft entry and displays the SQL batch. An operator can retry the
  original command after fixing the cause or, as a last resort, back up the
  data directory and set `Command.skip_apply` on the failed entry in place.
  All log entries remain. On normal restart rqlited skips the entire marked
  batch and continues replay.

See [the operator guide](../cmd/rqrecover/README.md) and
[the quarantine specification](../store/quarantine.go).

## Existing idea

Check out https://github.com/rqlite/rqlite/pull/3038/ for a similar idea, but which won't merge.
