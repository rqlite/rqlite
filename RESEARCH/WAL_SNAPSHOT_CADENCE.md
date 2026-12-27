# Can several Raft snapshots share one live SQLite WAL?

**Yes, in a small replay test.** I saved eight incremental snapshots while
checkpointing the live database twice. Every restore matched a separately
checkpointed reference database byte for byte. Repeated updates to the same
pages reduced writes during live checkpoints from 4 MiB to 1 MiB. Updates to
disjoint pages saved no bytes. The peak live WAL grew from 2 MiB to 8 MiB.

The most interesting application may be a **reader blocking a checkpoint**.
By the time SQLite reports that it could copy only some frames, rqlite has
already staged the committed changes. Can it install that snapshot, let Raft
trim the log and give SQLite more time to catch up?

## What would change

Today [CheckpointManager](../db/checkpoint_manager.go) compacts the WAL,
then asks SQLite to copy committed pages to the main file and truncate the
WAL. If SQLite reports that some frames remain to be copied, the manager
returns a retryable error. The [Store cancels the staged WAL](../store/store.go#L2811-L2825).
The next attempt repeats the work.

[Litestream](https://litestream.io/how-it-works/) captures batches of
committed WAL pages and schedules checkpoints separately. rqlite already
controls SQLite's automatic checkpoints and has a stronger boundary for
capture. [Raft pauses applies during Snapshot](https://pkg.go.dev/github.com/hashicorp/raft@v1.8.0#FSM).
One Raft entry can run multiple SQLite transactions. The batch must include
the last commit of the last applied entry and exclude every later entry.

Keep two positions for each live WAL generation.

| Position | Meaning | What depends on it |
| --- | --- | --- |
| Captured through frame N | Staged or installed snapshots cover the changes through N | Where the next compaction starts |
| Checkpointed through frame M | SQLite reports progress copying frames into the live main file | Whether that file can be used on its own |

Suppose a reader holds frame 128 and SQLite reports 512 frames in the log,
128 checkpointed. A snapshot covering all committed changes through frame
512 can be complete while the main file is behind. For the next snapshot in
that generation, pass **512** as the zero-based start to the
[compacting scanner](../db/wal/compacting_section_scanner.go).
Starting at 128 would copy some changes twice. Using the physical WAL
length can skip later commits if SQLite reuses space after a rollback.

## What worked locally

I copied the working tree's DB and snapshot packages to a temporary
directory and used SQLite 3.55.0 from go-sqlite3 v1.63.0. A temporary
change to [Conn.Checkpoint](../db/conn.go#L956) admitted the driver's
`CheckpointNoop` mode. [SQLite's NOOP call](https://www.sqlite.org/c3ref/wal_checkpoint_v2.html)
reports frame counts without moving pages. I checked the reported end
against a separate scan of the WAL with frame checksums enabled.

Two identical databases started with 1,024 rows, each with an integer
primary key, a counter and a 3,000-byte zero blob. Each of eight rounds
incremented the counters of 128 rows four times in four transactions.
The reference database ran a truncating checkpoint after each round.
The other database used one of the schedules below. Each row covers all
eight rounds and excludes the initial full snapshot.

| Rows updated | Snapshots | Live checkpoints | Peak WAL | Writes during live checkpoints | Staged WALs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Same 128 | 8 | 8 | 2.01 MiB | 4 MiB | 4.02 MiB |
| Same 128 | 8 | 2 | 8.05 MiB | 1 MiB | 4.02 MiB |
| Same 128 | 2 | 2 | 8.05 MiB | 1 MiB | 1.01 MiB |
| Disjoint groups | 8 | 8 | 2.01 MiB | 4 MiB | 4.02 MiB |
| Disjoint groups | 8 | 2 | 8.05 MiB | 4 MiB | 4.02 MiB |
| Disjoint groups | 2 | 2 | 8.05 MiB | 4 MiB | 4.02 MiB |

For each capture I checked the WAL salts, compacted just the new range
with [wal.Writer](../db/wal/writer.go), validated the [staged WAL](../snapshot/staging.go)
and installed it using the snapshot store's normal path header and sink.
I opened and [restored](../snapshot/restore.go) each new snapshot, then
reaped at the end and restored again. All comparisons passed. The live
database also matched the reference after each successful checkpoint.

I repeated the eight-snapshot, two-checkpoint schedule with a read
transaction held from the first update in each group of four rounds until
just before its final checkpoint. An extra `TRUNCATE` attempt with a 10 ms
busy timeout in the first round of each group returned busy with 128 of
512 frames checkpointed. Keeping the staged data still gave correct
restores through both groups, for both update patterns.

The write counts are differences in Linux [process `wchar`](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html)
around the live checkpoint calls in the runs without a held reader.
They exclude WAL generation, staging, reaping and the reference database.
The test used tmpfs, synthetic snapshot indexes and serialized writes.
It establishes a file-format result. It says nothing yet about physical
I/O, Raft latency, crash safety or how often real workloads revisit pages.

**Try taking fewer snapshots first** where Raft log growth and restart
time permit it. That saved more staging work in the repeated-update case.
Separate schedules make sense when Raft needs frequent snapshots but
SQLite can tolerate a larger WAL, or a slow reader keeps defeating retries.

## A first Store prototype

1. Start with ordinary incremental snapshots and the existing timeout.
   On a retryable busy result with valid counts and `0 <= M < N`, check
   that the staged range reaches the expected commit at N. Keep that WAL
   and complete the existing persistence path. Leave errors, unknown
   counts, full snapshots and unexpected generations on conservative
   recovery paths. Then try a shorter busy timeout.
2. Carry the captured position with the staged chain across skipped
   persistence. The [finalizer and release path](../store/store.go#L2829-L2902)
   must either retain every required range or force a new full baseline.
   Never advertise a successful snapshot until the sink has installed it.
   After a crash recover from the last installed snapshot and the Raft log.
   Reset both positions on database replacement or restore.
3. Keep the existing durable [fingerprint invalidation](../store/store.go#L2778-L2788)
   before any checkpoint attempt. Suppress the new fingerprint while the
   main file lags. Otherwise startup could discard the WAL and reuse a
   stale database. [Binary backup](../store/store.go#L1855-L1885) needs
   an explicit guarantee of a current main file. Handle the case where
   Raft has nothing new to snapshot but SQLite still needs a checkpoint.
   Require a complete checkpoint or use a consistent SQLite backup.
4. Treat [WAL reset detection](../db/wal_reset_watch.go) separately from
   capture. [SQLite can reuse a fully checkpointed WAL](https://www.sqlite.org/fileformat.html#walreset).
   Accept a reset only when the old generation is accounted for. Bound each
   scan by the validated commit end. Distinguish newly committed bytes from
   physical size in the [WAL ticker](../store/store.go#L3182) so an already
   captured WAL cannot keep triggering empty snapshots. Retain a separate
   space limit and a policy for long-lived readers when that limit is hit.

## What would settle it

Run three nodes with fixed-rate writes, with and without a reader that
outlives several snapshot attempts. Compare today's behavior, a higher
snapshot threshold, and publishing on partial progress. Only then try
skipping checkpoints deliberately. Measure failed attempts, total apply
pause per minute, longest pause, p99 and p99.9 write latency, peak WAL and
Raft log sizes, disk traffic through the final reap and restart time.
One very long fourth checkpoint could outweigh three short pauses.

Force a rollback with spilled frames, concurrent backups, database growth
and shrinkage, WAL reset and append, a skipped Persist, failed syncs, and
crashes on either side of sink publication. Restore a new follower at
each boundary and check that later non-idempotent writes apply exactly
once. Reject the approach if recovery ever needs an uninstalled WAL or if
the simpler threshold change meets the same latency and recovery goals.
