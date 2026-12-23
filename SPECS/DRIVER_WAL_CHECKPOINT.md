# Expose native WAL checkpointing in the rqlite SQLite driver

Work in a writable checkout of [rqlite/go-sqlite3](https://github.com/rqlite/go-sqlite3). The deliverable for this session is a driver method and its tests. The rqlite server currently uses driver v1.60.0 and executes `PRAGMA wal_checkpoint` on its single writer. A later server change will call this method on that same writer. SQL authorization is a separate follow-up.

## Driver contract

Add an exported method on `*SQLiteConn` that calls `sqlite3_wal_checkpoint_v2` directly on the receiver's SQLite handle. Use the following signature as a starting point.

```go
func (c *SQLiteConn) WALCheckpoint(schema string, mode CheckpointMode) (busy bool, logFrames, checkpointedFrames int, err error)
```

Expose named modes for at least `RESTART` and `TRUNCATE`, using the SQLite constants. Target one named schema per call. rqlite will pass `"main"`. Default an empty schema name to `"main"`, following the driver's file-control methods. SQLite leaves frame counts undefined when asked to checkpoint all attached databases. Use the connection's current busy handler and synchronous setting. [SQLite checkpoint API](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html)

| SQLite result | Go result |
| --- | --- |
| `SQLITE_OK` | Return `busy=false`, both frame counts from SQLite, and a nil error. Preserve `-1, -1` for a database in DELETE journal mode. |
| `SQLITE_BUSY` | Return `busy=true`, both frame counts from SQLite, and a nil error. The caller needs those counts even when truncation is blocked. |
| Other errors, including `SQLITE_LOCKED` | Return a driver error carrying the SQLite result code. Use the driver's existing closed-connection error for a closed handle. |

`checkpointedFrames` includes frames that were already checkpointed before the call. rqlite uses the distinction between fewer than `logFrames` and exactly `logFrames` to decide how to resume an incremental snapshot. Use the fork's existing cgo header and connection-lifetime conventions. Handle an invalid mode explicitly because SQLite can return `SQLITE_MISUSE` without setting the connection's last error.

## Regression tests

Use a temporary on-disk database and pin each connection used by the test. Disable auto-checkpointing during setup. Establish each reader's snapshot by reading the test table inside an explicit transaction. Use a short busy timeout on the writer.

1. Write committed frames. Check that `RESTART` succeeds and reports all frames checkpointed. Check that a successful `TRUNCATE` returns zero counts and leaves a zero-byte WAL while the writer is still open.
2. On a populated WAL, hold a reader on an earlier snapshot, then commit another write. Request `TRUNCATE`. Assert `busy=true`, `err=nil`, and `0 <= checkpointedFrames && checkpointedFrames < logFrames`.
3. Release the earlier reader, then establish a reader on the latest WAL snapshot. Request `TRUNCATE` again. Assert `busy=true`, `err=nil`, and `checkpointedFrames == logFrames && logFrames > 0`. Release the reader and verify that retrying the same call truncates the WAL. Use relationships between frame counts so the test is independent of page layout.
4. Cover a database in DELETE mode, an unknown schema, an invalid mode, and a closed connection. Exercise the exported method through a pinned `database/sql.Conn.Raw` callback as rqlite will.

## Harness verification

Format the changed Go files. Run the focused checkpoint tests repeatedly, then run the driver's full checks from the fork root with cgo enabled. At v1.60.0 the fork's CircleCI runs the following commands. [Driver CI](https://github.com/rqlite/go-sqlite3/blob/v1.60.0/.circleci/config.yml)

```sh
go vet
go test -v -failfast ./...
go test -v -failfast -race ./...
```

Report the exported signature, the busy-result behavior, and the outcome of each check. The next rqlite session will update the driver dependency, adopt the method in `db.Conn.Checkpoint`, and run the server's tests against that integration.
