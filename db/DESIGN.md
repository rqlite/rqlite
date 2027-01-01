# DB Package Design

## Purpose

The `db` package is rqlite's wrapper around SQLite. It owns the SQLite database file, the WAL, the connection pool, and the lifecycle of every PRAGMA that affects how rqlite coordinates with SQLite. Above this package the rest of rqlite is largely SQLite-agnostic — the Store talks to a `SwappableDB`, the snapshot subsystem talks to a `CheckpointManager`, CDC consumers receive normalized `CDCEvent` protobufs, and so on.

The package's job is to take SQLite's defaults — which assume a single application has full control over the file — and reshape them so that SQLite is safe to run *under Raft consensus*: writes are serialized, the WAL never disappears unexpectedly, and the checkpoint cadence is dictated by the snapshot subsystem rather than by SQLite's autocheckpointer.

## Background: How rqlite Uses SQLite

rqlite runs SQLite in WAL journal mode with `SYNCHRONOUS=OFF`. This is much faster than the SQLite default but normally unsafe — a crash mid-write can leave the file inconsistent. rqlite is comfortable with this because every committed write has already been durably stored in the Raft log on a quorum of nodes. If a node crashes and its SQLite file is corrupt, the cluster has the data and the node can be rebuilt from the snapshot store and the log.

This shifts a lot of responsibility into the `db` package. SQLite's normal "I'll checkpoint when the WAL grows too big" and "I'll checkpoint when you close the database" behaviors become actively *harmful*: the snapshot store needs to know exactly what is in the WAL at any given moment, and a process restart must leave the WAL intact so the rest of rqlite can decide whether to replay or discard it. The package disables both behaviors and exposes its own checkpoint primitives instead.

## Writer, Readers, and Connections

A database is two sources of connections to the same file, each with its own policy:

- The writer. One read-write connection, held in a pool of size one so that writes are serialized. It is the connection that creates the WAL files at open, checkpoints, vacuums, changes the synchronous mode, and runs every statement that changes the database. It is also the only place the CDC hooks are installed, since only it can commit a change.
- The reader pool. Any number of read-only connections (`mode=ro`, `_query_only`), with an idle timeout and a configurable size limit. Queries, dumps, schema reads and the read-only check of a statement all run on a reader. The default configuration also stops a reader attaching any database at all, since SQLite treats ATTACH as a read-only statement and the read-only mode alone would not stop it.

Every connection, writer or reader, refuses to attach a database file. This stops `ATTACH DATABASE`, and with it `VACUUM INTO`, which attaches the file it writes to, so no statement can read or create a file outside the database. A plain `VACUUM` is unaffected.

The split exists because SQLite's WAL mode allows readers to run concurrently with a writer. Sending all reads through the reader pool lets `Query` execute alongside an in-flight write without serializing against the writer. A `Request`, which may mix reads and writes, runs every statement on the writer so that a read inside a transaction sees the writes before it.

The unit of work is a connection, `Conn`. Executing, querying, dumping, checkpointing and reading or setting a pragma are all methods on a connection. The methods on `DB` are conveniences that borrow a connection from the right source, call the method, and return it. A caller that needs several statements on one connection can borrow one itself with `AcquireWriter` or `AcquireReader` and return it when done. Holding the writer blocks every other write on the database, because there is only one.

A pool of size one serializes writes on a single connection, but it does not guarantee that connection lives forever: `database/sql` can discard it — for example, after the context of a transaction is cancelled or times out — and open a replacement. `PRAGMA wal_autocheckpoint=0`, which disables SQLite's automatic checkpointer, is per-connection, so a replacement would otherwise arrive with `wal_autocheckpoint=1000` and SQLite would silently start checkpointing behind the snapshot subsystem's back. Everything in a connection's policy is therefore applied when the connection is opened, so every connection — including any replacement — has it.

`Open` also forces the WAL files into existence at open time when WAL mode is requested. SQLite normally creates `-wal` and `-shm` lazily on the first write; the writer executes `BEGIN IMMEDIATE; ROLLBACK` on its single connection to materialize them, then calls the driver's `WALCheckpoint` on the main database in `TRUNCATE` mode. This matters because external read-only connections (and startup checks elsewhere in rqlite) need to be able to see the WAL files even on a brand-new database.

`Close` closes the reader pool first and the writer second. The order matters in the rare case where the policy does want close-time cleanup (see below) — that cleanup must run on the writer connection, which has to outlive any reader.

## Connection Policy

A `ConnConfig` is everything decided about a connection when it is opened: which extensions it loads, whether SQLite may checkpoint when it closes, whether it enforces foreign keys, which hooks it carries, and whether its statements are traced. A `Config` holds one `ConnConfig` for the writer and one for the readers, plus the journal mode and the reader limit they share. The two policies are usually the same apart from the hooks, which belong to the writer alone.

The policy is applied inside a connect hook on a SQLite driver value which is never registered with `database/sql` by name: the database is opened through a `driver.Connector` built from the policy and the DSN. This is what allows a writer and a reader pool to be opened with different policies, any number of databases to be opened in one process, and tests to configure hooks freely, none of which the name registry allowed.

The connection hook applies rqlite's settings before calling `RegisterPragmaAuthorizer`. The [writer and reader allowlists](pragma.go) govern every statement SQLite prepares on that connection. Unlisted PRAGMAs return `SQLITE_AUTH`. The driver permits only the bare form of a `ReadOnly` entry. A metadata query such as `table_info(t)` therefore needs `FullAccess`, while commands such as `wal_checkpoint` that do work even without arguments are denied entirely.

For maintenance, `internalPragma` can temporarily allow a single additional PRAGMA. It holds the driver connection lock until it consumes the result, closes the statement and restores the original policy. A failed restoration causes `database/sql` to discard the connection. Client SQL never enters this path. Status reads memory and build information through the writer and reports `busy_timeout` only for the writer.

The writer accepts the `PRAGMA foreign_keys=OFF` statement at the start of a SQL dump. Older virtual table dumps that set `writable_schema` fail authorization. Binary backups avoid those statements.

Raft replay applies the same PRAGMA restrictions as live requests. If an older node accepted a statement that is now denied, replay can stop partway through a SQL batch and omit its remaining writes. A snapshot taken on the original version after those writes preserves their results. Mixed versions can also disagree about the result of a newly submitted batch.

The checkpoint-on-close setting controls `DBConfigNoCkptOnClose`, a method exposed by rqlite's go-sqlite3 fork (`github.com/rqlite/go-sqlite3`) that turns off SQLite's "checkpoint when the last connection closes" behavior for the lifetime of the connection. The default policy disables it because of v9's design rule:

> When rqlite closes the database — including on hard process exit — the WAL must remain intact.

If SQLite checkpointed and removed the WAL on close, a crash between "last write" and "next snapshot" would erase data that has not yet made it into the SQLite file. By keeping the WAL around, restart logic can replay or discard it deliberately rather than have the choice forced by SQLite. The policy with checkpoint-on-close enabled exists for the rare case (`CheckpointRemove`, used during WAL replay) where rqlite *does* want SQLite to do its normal close-time cleanup.

The fork also adds the preupdate, update, and commit hook registration methods (`RegisterPreUpdateHook`, `RegisterUpdateHook`, `RegisterCommitHook`) that the CDC integration depends on. Without the fork, neither the close-time control nor the preupdate hook would be available.

## Query planner statistics and Raft

SQLite uses statistics in `sqlite_stat1` to choose between plans such as an index scan and a table scan. The two scans can visit the same rows in different orders. For an `INSERT ... SELECT` without `ORDER BY`, that can change which row `LIMIT 1` selects or which generated ID each copied row receives. [Test_MultiNode_AutoOptimize_NoDivergence](../store/store_multi_test.go) covers both cases.

Running `PRAGMA optimize` during local snapshots allowed nodes to update statistics at different points in the Raft log. Replicating the pragma would fix the timing but still leave each node to decide which tables to analyze. SQLite's [table selection rules](https://www.sqlite.org/pragma.html#pragma_optimize) depend on two local inputs.

- **Connection history.** By default, SQLite considers tables whose index statistics the planner has used on this connection. It also considers tables with indexes missing statistics. Setting the `0x10000` bit makes SQLite consider all eligible tables, regardless of connection history.
- **B-tree layout.** For tables with existing statistics, SQLite checks for roughly tenfold growth or shrinkage since the last analysis. The `IfSizeBetween` opcode estimates the current row count from the first leaf page and its ancestors. Two databases with identical rows can fall on opposite sides of the threshold. `PRAGMA optimize=0x10002` still performs this check.

### How the leader chooses the tables

The [Store leader](../store/DESIGN.md#other-background-activity) calls `DB.AnalyzeStatements` to run `PRAGMA optimize=0x10003`. The extra `0x01` bit asks SQLite to return the SQL it would run without executing it. This requires the writer because SQLite can start a write transaction even in debug mode. The DB layer validates each result as a single statement of the form `ANALYZE "main"."foo"` and preserves SQLite's quoting.

The Store passes the requested limit to `DB.AnalyzeStatements`. Automatic optimization uses `DefaultAnalyzeLimit` (1,000). If SQLite recommends any tables, the DB layer prepends `PRAGMA analysis_limit=N` with that limit to the returned statements. The leader submits the batch in one Raft transaction. The limit belongs to the connection, so each node sets it on the same write connection that runs the subsequent `ANALYZE` statements. The setting persists on that connection until changed or the connection closes. An empty batch produces no Raft entry.

### Full and approximate analysis

For a named table, `ANALYZE` derives statistics from the data. Query frequency does not enter the calculation. A limit of zero scans every index entry. With [`analysis_limit=1000`](https://www.sqlite.org/lang_analyze.html#approx), SQLite walks each index in key order. After about 1,000 entries it stops if the leading key has changed. Otherwise it seeks to the next distinct leading key and reads up to about 1,000 more entries. This sampling uses no randomness.

We tested SQLite 3.55.0 (`go-sqlite3` v1.63.0) with three copies of a table analyzed at 6,000 rows. We inserted the same remaining rows in different orders to vary the B-tree layout. Each copy ended with 50,000 rows and 37 distinct values in the first column of a two-column index. The table shows that index's `sqlite_stat1.stat` after each operation.

| Insertion order | Database pages | `optimize=0x10002` | Explicit `ANALYZE`, limit 1000 | Explicit `ANALYZE`, limit 0 |
| --- | ---: | --- | --- | --- |
| Ascending | 635 | `6000 163 1` | `50000 1001 1` | `50000 1352 1` |
| Descending | 914 | `50000 1352 1` | `50000 1001 1` | `50000 1352 1` |
| Shuffled | 663 | `6000 163 1` | `50000 1001 1` | `50000 1352 1` |

Only the descending copy triggered reanalysis under `optimize`. Explicit `ANALYZE` produced identical statistics across layouts at each limit. In this build, even limited analysis uses an exact count for the first number. Sampling changed the estimated rows per distinct leading key from 1,352 to 1,001. SQLite may change the sampling algorithm, so recheck this behavior when upgrading SQLite or changing the replicated limit.

## SwappableDB

`SwappableDB` is a thin synchronization wrapper around `*DB`. Every method takes an `RWMutex` read lock, delegates to the inner `*DB`, and unlocks. The single method that takes the write lock is `Swap`, which closes the current database, removes the on-disk files, renames a replacement file into place, reopens the writer and the reader pool from the `Config` the database was first opened with, and recreates the `CheckpointManager` (which has to start over because the new database has fresh WAL salt values).

A `SwappableDB` does not hand out connections. A connection held across calls would have to keep the swap lock for as long as it is held, so that a swap cannot close the database underneath it, and deciding when that is safe belongs to the caller that schedules writes.

The wrapper exists because callers — the FSM, the HTTP layer, the auto-backup uploader, the CDC collator — all hold a long-lived reference to "the database" and must not see a closed `*DB` while a swap is in flight. `Swap` happens during Restore (after a snapshot is loaded), Load (operator-initiated database replacement), and recovery flows. Without the wrapper, every caller would need its own coordination, or the Store would have to broadcast a "stop using the DB" signal across the codebase.

## Checkpointing

Checkpointing — moving committed WAL frames into the database file and (in TRUNCATE mode) shrinking the WAL back to zero — is the single most coordination-sensitive operation in the package. Three things happen during a checkpoint:

1. The WAL is read and frames are written into the database file. This requires no readers to be holding a snapshot of the WAL state past the frames being moved. SQLite's busy timeout governs how long the checkpoint will wait for readers to release.
2. The WAL file is truncated (in TRUNCATE mode). This requires *exclusive* access to the WAL.
3. The checkpoint may run partially and stop, leaving a coherent intermediate state that the next attempt has to reason about.

Both the `DB.Checkpoint*` family of methods and the `CheckpointManager` switch SQLite to `SYNCHRONOUS=FULL` for the duration of the checkpoint, then restore the prior mode. This is the same fsync strategy described on rqlite.io/docs/design: pages that have just landed in the database file must be durable on disk before the snapshot subsystem treats them as committed.

### CheckpointManager (the v10 motivation)

Prior to v10, checkpointing was effectively "wait forever for readers to release, then truncate." A persistently-blocked reader could stall checkpointing indefinitely, which would in turn stall Raft's log truncation and bring write throughput to a halt across the cluster. The `CheckpointManager`, introduced in v10, replaces the wait-forever loop with a bounded, recoverable strategy:

1. **Compact the WAL into the snapshot writer first.** `wal.NewCompactingFrameScanner` reads the WAL and emits only the latest version of each page (subject to transaction boundaries), so the bytes that go into the snapshot are the minimum needed to bring a follower to the same state. This work is pure read — no checkpoint lock is held — so a slow reader does not block it.
2. **Then attempt a TRUNCATE checkpoint with a bounded timeout.** Whatever happens, the manager updates its bookkeeping based on the three possible outcomes encoded in `CheckpointMeta`:
   - **Truncated** (`Code == 0`): the WAL is reset and the manager clears its state.
   - **Pages partially moved** (`pnCkpt < pnLog`): readers are still holding old frames. The next attempt can resume from the same WAL position; the manager returns `ErrDatabaseCheckpointBusy` (a `RetryableError`) and stays in its previous state.
   - **All pages moved but file not truncated** (`pnCkpt == pnLog`): SQLite is between "I moved everything" and "I freed the file." The next attempt has to handle two possible futures, and which future occurred is only knowable from outside.

The third case is the subtle one. When the next checkpoint runs, SQLite may have either kept appending new frames at the *end* of the WAL (so the saved `nextFrameIdx` is still the right place to resume) or *reset* the WAL and started writing new frames at the beginning (so `nextFrameIdx` is now nonsense). The manager can tell which happened by reading the salt values from the WAL header before it scans: if the salt has changed, the WAL was reset, the bookkeeping is discarded, and the scan starts at frame zero. The `WALReset` field on `CheckpointManagerMeta` exposes this transition for callers that care (mostly stats and tests).

The net effect is that no reader, no matter how slow, can prevent forward progress. Each checkpoint either truncates, makes partial progress that the next attempt continues from, or returns retryable-busy without touching state. Snapshot creation can keep up with write traffic.

## The wal/ Subpackage

`db/wal` is a byte-level reader and writer for the SQLite WAL file format. It exists because `CheckpointManager.Checkpoint` needs to *compact* the WAL — produce a smaller, equivalent WAL containing only the latest committed version of each page — before handing it to the snapshot subsystem. SQLite's own checkpoint primitive moves frames into the database file, not into a new WAL file, so this work has to be done outside SQLite.

The reader (`wal.Reader`, derived from the LiteFS reader) walks WAL frames, verifies salt and (optionally) checksum, and stops at the first invalid frame — which is also how it detects the end of the valid prefix in a WAL that may contain trailing garbage from interrupted writes.

Two iterators sit on top of the reader:

- **`FullScanner`** emits every frame in order, used when an exact copy is needed.
- **`CompactingFrameScanner`** scans frames into a `(pgno → latest committed frame)` map, then emits the survivors in file-offset order. It honors transaction boundaries: frames between a non-committing frame and its commit are buffered in a temporary map and only merged into the survivor set once the commit lands. Frames after the last commit frame are never emitted: a transaction that was rolled back, or interrupted, leaves them in the WAL, and SQLite ignores them too.

The compacting scanner has a `fullScan` mode that verifies every frame's checksum (required when starting from frame zero) and a fast mode that skips the page-data read entirely and trusts SQLite's salt for validity. The fast mode is what the `CheckpointManager` uses on the live WAL — SQLite has just produced it, so it is trusted. Frame-data buffers are reused across `Next()` calls (`pageBuf`), so scanning a multi-gigabyte WAL does not allocate per frame.

Compaction also reuses checksums instead of recomputing them. A WAL of `32 + N*(pageSize+24)` bytes is reduced to `32 + U*(pageSize+24)` bytes, where `U` is the number of unique pages. The WAL checksum advances 8 bytes at a time by the linear map `A = [[1,1],[1,2]]` plus a data contribution, so a frame is an affine transform of the running checksum. Each frame therefore carries the two source checksums that bracket it, `Prev` and `Source`, and `Writer` applies that transform to whatever state it has reached: `O = Source + A^(1+pageSize/8) * (O - Prev)`. The extra `1` is the 8 checksummed bytes of the frame header; the page contributes `A^(pageSize/8)`.

Because the transform is relative rather than absolute, the emitted chain is correct for any subset of frames. A caller that consumes some frames before handing the rest to a `Writer`, or a scan that resumes partway through the WAL, still gets a valid WAL. Neither path re-scans page data to produce checksums: the seed costs one 24-byte frame header read at most. Copying a page into the output still reads it, but nothing hashes it. `Frame.HasChecksums` marks that the pair is present; a frame without it is rejected rather than silently hashed.

`wal.Writer` consumes any `WALIterator` and writes a freshly-checksummed WAL stream to an `io.Writer`. The compaction round-trip — `CompactingFrameScanner` into `Writer` into the snapshot's staging directory — is the entire incremental-snapshot WAL pipeline.

## CDC Integration

Change Data Capture is wired through SQLite's preupdate, commit, and rollback hooks. The hooks are part of the writer's connection policy, so they are installed on the write connection — the only one that can change the database — when it is opened, and on any replacement. The preupdate hook is also where raw SQLite preupdate data is converted into a `CDCEvent` protobuf (including `normalizeCDCValues`, the row-data conversion), so hook targets only ever see normalized events.

`CDCCollator` (in `cdc_collator.go`) is the in-package hook target. It does no I/O and has no channel: it simply gathers the events produced by one database change entry — in practice, one Raft log entry — so the caller can retrieve them once the entry has been fully applied. It keeps two lists:

- **`pending`** — events from the transaction currently in progress. The preupdate hook appends to it.
- **`events`** — events from transactions that have committed since the last `Reset`.

The commit hook moves `pending` onto the end of `events`; the rollback hook discards `pending` and leaves `events` alone. The split exists because a single change entry can contain several autocommit transactions — a bulk request without an enclosing transaction commits once per statement — so one entry can see many commits, and a rollback of a later statement must not throw away the events of earlier statements that did commit. An earlier design delivered events from inside the commit hook, one group per commit; collecting across commits and handing over the whole set afterwards is what lets every request in a bulk request contribute its events to the entry's single event group.

The caller's protocol is `Reset` before applying the entry, then `Events` after execution has finished. `Reset` drops both lists by releasing the storage rather than truncating it, so a slice previously returned by `Events` is never modified and can be handed off without copying. The collator is not safe for concurrent use and does not need to be: the hooks run on the goroutine executing the SQL, and the caller reads the result only after that execution returns.

Column names are resolved in the commit hook, through the `ColumnsNameProvider` passed to `NewCDCCollator` (the Store passes its `SwappableDB`), and cached per table for the duration of that one commit. They are resolved at commit rather than when `Events` is called because a later transaction in the same entry may alter the table, and each event must carry the column names that were in effect when its transaction committed. A failed lookup is recorded in the event's `Error` field rather than failing the commit. The commit hook always returns true: CDC bookkeeping must never cause a transaction to be rolled back.

The rollback hook fires when SQLite rolls back an autocommit statement or a transaction managed by the DB API. Events must not be discarded merely because a statement returns an error: SQLite's `FAIL` conflict resolution can retain and commit changes made before the error. SQLite does not notify this hook about statement rollback within an explicitly opened SQL transaction or `ROLLBACK TO` a savepoint; CDC does not yet account for those partial rollbacks.

The Store owns the collator's lifecycle and everything downstream of it. It creates the collator when it opens, puts the three hooks in the writer's connection policy, calls `Reset` before applying each entry, and after applying it wraps any collected events in a group stamped with the entry's Raft index and sends that group to the CDC service. Because the policy is kept by the database and applied again on every swap, the hooks are in place on the writer after a Load without the Store doing anything further.

## Boundary Checks

A few small utilities in `state.go` exist to catch user input that would break invariants the rest of the package depends on:

- **`IsBreakingPragma`** lets the Store reject `wal_checkpoint`, `optimize` and changes to `journal_mode`, `wal_autocheckpoint`, `synchronous` and `query_only` before Raft replication. The SQLite authorizer independently enforces the full policy for each connection.
- **`IsValidSQLiteFile` / `IsValidSQLiteData`** — magic-byte checks on file headers, used before swapping a file in or accepting a restore payload.
- **`IsValidSQLiteWALFile` / `IsValidSQLiteWALData`** — magic and version checks for WAL files, used before WAL replay.
- **`IsWALModeEnabled` / `IsDELETEModeEnabled`** — read bytes 18–19 of the SQLite header to detect the journal mode without opening the file.

These all guard against operator mistakes (wrong file passed to `/db/load`, mismatched format from a restore source) without the noise of trying to open the file and parse the resulting SQLite error.

## Backup, Serialize, Dump, ReplayWAL

Several utilities expose SQLite's data in different shapes for callers that need it:

- **`Backup`** uses SQLite's online backup API (`copyDatabaseConnection` → `sqlite.Backup.Step`) to copy a consistent snapshot to a new file while writes remain in flight. The destination is set to `journal_mode=DELETE` so the result is a portable, single-file SQLite database. With `vacuum=true`, the destination is vacuumed afterwards.
- **`Serialize`** returns the database as a byte slice — for WAL-mode databases it first round-trips through `Backup` to a temporary file, since serializing a live WAL would produce inconsistent bytes.
- **`Dump`** writes a SQL text rendering of the schema and data, suitable for restore through `/db/load?fmt=sql`. A SQL dump recreates virtual tables with `CREATE VIRTUAL TABLE`, then replaces the initial contents of their shadow tables with the saved rows. Restoring the dump requires the corresponding SQLite modules and works with `writable_schema` disabled.
- **`ReplayWAL`** (in `state.go`) takes one or more WAL files, renames each into place, and runs `CheckpointRemove` to fold it into the database. Core to compaction processes that rqlite runs.

## Extensions

Loaded extensions are part of the connection policy, so every connection of both roles loads the same set when it is opened. `ValidateExtension` is a sanity check: it opens an in-memory database with an empty policy and tries to load the extension, returning an error if the extension is incompatible. The extensions themselves are managed by the `db/extensions` subpackage, which is just an on-disk store of extension `.so` files.

## Key Design Decisions and Trade-offs

- **rqlite owns the WAL lifecycle.** SQLite's autocheckpointer is disabled (`PRAGMA wal_autocheckpoint=0`), close-time checkpointing is disabled (`DBConfigNoCkptOnClose`), and both are applied when each connection is opened, so neither can be silently re-enabled by a fresh connection. This is what lets the snapshot subsystem reason about what is in the WAL at any moment.

- **Synchronous=OFF in steady state, FULL during checkpoint.** Performance comes from `SYNCHRONOUS=OFF` (Raft provides durability across the cluster), but the checkpoint is the moment when SQLite assumes "what is in the file is durable" — so the checkpoint path temporarily switches to FULL and switches back.

- **No checkpoint on close, even on graceful shutdown.** Surviving the WAL is more important than a tidy on-disk file. On the next start, the rest of rqlite decides what to do with the leftover WAL. A tidy-shutdown policy (used by `CheckpointRemove`) exists for the few code paths that actually want SQLite's old behavior.

- **Bounded checkpointing replaces wait-forever (v10).** The v10 `CheckpointManager` ensures a slow reader cannot stall checkpointing — and therefore cannot stall Raft log truncation. The cost is the bookkeeping for the partial-checkpoint case, including the WAL-salt comparison that distinguishes "WAL was reset" from "WAL was appended" between attempts. The benefit is that write throughput no longer collapses when one node has a slow reader.

- **A writer and a reader pool, each with its own policy.** Read concurrency comes from the read-only pool; write coordination comes from holding the writer to one connection. This mirrors SQLite's underlying single-writer model, and it gives per-role settings — hooks on the writer, a size limit on the readers — a place to live.

- **The connection is the unit of work.** Every operation is a method on a connection, and the database's own methods only borrow and return one. A caller that needs several statements on one connection, as a client transaction would, borrows it the same way. What the database does not decide is when holding the writer is safe, since a held writer blocks every write applied through the Raft log; that is a scheduling question for the store.

- **CDC events are collected per change entry, not delivered per commit.** The `CDCCollator` accumulates events across every commit in an entry and the Store retrieves them once the entry is applied. This keeps delivery, back-pressure, and Raft-index stamping in the Store, leaves the hook path free of I/O, and means a multi-statement entry yields one complete event group. The collator stays in `db/` because it is defined entirely by SQLite's hook semantics — what commits, what rolls back, and when column names are valid.

- **WAL parsing is byte-level, not via SQLite.** Compacting the WAL requires reading frames and selecting the latest per page across transaction boundaries, which SQLite does not expose. The `wal/` subpackage reimplements just enough of the WAL format (derived from LiteFS) to do this, with checksum and salt validation.

- **SwappableDB instead of broadcasting "stop".** A central RW-mutex around the database handle is simpler than coordinating every caller during a swap, and the `RLock`-on-each-call cost is negligible relative to SQLite work.
