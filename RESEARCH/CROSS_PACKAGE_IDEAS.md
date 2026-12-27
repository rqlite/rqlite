# Which snapshot work can rqlite avoid?

**Start with the cost of fast restart on a busy node.** Even a tiny
incremental snapshot causes a scan of the entire live SQLite file. Try
paying for that scan only when a node is going to reuse the result. The
more ambitious experiment is to [keep taking Raft snapshots when an old
reader blocks a SQLite checkpoint](WAL_SNAPSHOT_CADENCE.md). A local test
restored eight successive snapshots with only two complete live checkpoints.

These reports use the working tree at `b5875c37`, including local changes.
It already [defers staged WAL syncs](../store/store.go#L2829-L2887) until
persistence or release, as proposed in the [earlier study](SNAPSHOT_OPT_IDEAS.md).
The [earlier pause measurements](FSM_SNAPSHOT_OPT.md) are useful for picking
experiments. Remeasure before estimating savings on this version.

## Where to start by workload

| Symptom | First comparison | What would justify a change |
| --- | --- | --- |
| Writes slow down after the FSM resumes | [Keep the Raft log for one snapshot](STORE_IDEAS.md#1-find-out-whether-trimming-the-raft-log-stalls-the-next-writes) | New appends stop queuing behind log deletion |
| Small writes to a large database | [Skip routine restart fingerprints](#1-make-fast-restart-a-choice-about-when-to-pay-for-it), then separately [reap less often](SNAPSHOT_STORE_IDEAS.md#1-let-recovery-cost-guide-how-often-to-reap) | Fewer bytes read and faster writes within the restart budget |
| Bulk upserts repeatedly touch the same rows | [Vary the writer cache](DB_IDEAS.md#1-find-bulk-transactions-that-rewrite-their-own-wal-frames) | Fewer spills and lower apply latency at acceptable memory use |
| Checkpoints time out during SQL exports | [Spool the dump locally](DB_IDEAS.md#2-release-the-sql-dumps-read-transaction-before-a-slow-download) | Shorter reader lifetime and fewer checkpoint retries |
| Old readers routinely outlast snapshots | [Keep the staged WAL on partial checkpoint progress](WAL_SNAPSHOT_CADENCE.md) | Raft can trim its log while the reader is active, with bounded WAL growth |
| Followers repeatedly install snapshots | [Keep enough log history to finish joining](STORE_IDEAS.md#3-retain-enough-logs-for-a-slow-follower-to-finish-joining) | A single transfer suffices under the same load |
| A full snapshot stalls the first writes after a load | [Defer the full stream header](#2-move-the-full-snapshot-checksum-out-of-the-apply-pause) | Pause time stops scaling with database size |
| Backup traffic is high relative to changes | [Check the remote ID earlier](#3-check-whether-a-backup-is-needed-before-building-it), then [archive incremental snapshots](#4-offer-restores-at-retained-snapshot-indexes) | Less local scratch I/O and fewer uploaded bytes per restore point |

## 1. Make fast restart a choice about when to pay for it

Three things happen at different frequencies. The [Store](../store/store.go#L2778-L2788)
removes the previous `clean_snapshot` marker and syncs the Raft directory
before checkpointing. During [Persist](../store/fsm.go), the
[fingerprint finalizer](../store/store.go#L3333-L3369) reads the **whole
live database** and syncs a new marker. Every few snapshots, the reaper
also reads the **snapshot database** to update its checksum. These are
separate files with different lifetimes.

For a fixed 10 GiB database and 105 successful incrementals, that is
**1,050 GiB of logical reads for fingerprints**. Under the assumptions of
the [reaping example](SNAPSHOT_STORE_IDEAS.md#1-let-recovery-cost-guide-how-often-to-reap),
another 150 GiB goes to base checksums. A warm cache can absorb much of
the traffic. Measure device reads, CPU and cache misses when changing
fingerprint frequency alone, then when changing reap frequency alone.

[MySQL's shutdown modes](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_fast_shutdown)
make a trade between doing work now and paying for recovery later. In rqlite
the choice is whether to maintain a reusable copy of an already recoverable
snapshot during steady traffic. Keep all snapshot store checksums, syncs
and Raft durability settings.

**First experiment.** In a temporary build, skip creating routine
fingerprints. Keep today's durable invalidation before the first checkpoint
that might change a marked file. Initially keep every directory sync too,
to isolate the scan and marker write. Measure the extra time to restore
after killing the process. [Startup already restores without a valid
marker](../store/store.go#L573-L642).

If the result is promising, try creating a fingerprint on a successful
[final snapshot at shutdown](../store/store.go#L977-L989) or after a quiet
interval. Record the database generation, file identity and snapshot index
and term at a complete checkpoint. Require the same installed snapshot and
unchanged file before publishing the marker. Cancel a background scan when
another checkpoint or swap needs the file. If shutdown finds nothing new
to snapshot, use only a proven match or leave the marker absent.

A second experiment could omit repeated directory syncs **only after a
successful durable removal** and while all marker publishers are excluded.
A missing file after an interrupted removal is insufficient evidence.
Exercise crashes around removal, checkpoint, marker rename and sink close,
including a failed sync, restore, load and skipped persistence. If planned
restarts stay fast but crash recovery exceeds the operator's budget, keep
the current policy for that deployment.

## 2. Move the full snapshot checksum out of the apply pause

The [full path](../store/store.go#L2746-L2766) calls
[`NewSnapshotStreamer`](../snapshot/streamer.go) while Raft applies are
stopped. Building the header reads the whole database to get its CRC32C.
Then [Persist](../snapshot/state.go) streams it to the sink, which
[checksums the incoming bytes](../snapshot/sink_full.go) as it writes.
The fingerprint reads the source a third time.

I timed just `NewSnapshotStreamer` and `Open` on checkpointed SQLite files
on Linux tmpfs. The median of nine warm calls after one warmup was **2.8 ms
at 16 MiB and 40.3 ms at 257 MiB**. The table had one 3,000-byte blob per
row. These times exclude the checkpoint, actual streaming and Raft. They
show the cost of building a header even when the file is memory resident.

**First experiment.** Preserve the current wire format. Capture a stable
view of the checkpointed file during `Snapshot` and build the header from it
at the start of `Persist`. The [Raft FSM contract](https://pkg.go.dev/github.com/hashicorp/raft@v1.8.0#FSM)
allows writes to resume then. They can continue into the WAL. The source
must remain unchanged until streaming finishes. Pin the original file and
track database replacement. Reopening the pathname after a
[swap](../db/swappable_db.go) could snapshot the wrong database. Release
the view even when Raft skips persistence.

Test a load or restore during persistence, in-place modification, an
interrupted transfer and a skipped Persist. Verify the installed state at
the original index and ensure a later database never inherits its marker.
Compare the [stream setup and FSM timers](../store/snapshot_metrics.go)
against total persistence time and client latency. Only then consider
reusing the header checksum for the fingerprint, with independent sink
verification and proof that the live file still represents that same view.

## 3. Check whether a backup is needed before building it

This is the smallest change to investigate. A newly started
[auto-backup uploader](../auto/backup/uploader.go#L133-L196) can have a
zero local upload index while the destination already has the current
backup. It calls [Provide](../store/provider.go) and fills a temporary file
before it checks the remote ID. A match skips the upload and leaves the
local upload index at zero. This can recur on every eligible tick while the
database stays unchanged.

In a temporary test I called the real uploader's `upload` method five times
with a mock provider producing 1 MiB at index 1234 and mock storage always
reporting ID `1234`. I then moved the existing remote lookup before
temporary file creation in the test copy. The `auto/backup` tests passed.

| Lookup order | Remote checks | Temporary backups | Bytes generated | Uploads |
| --- | ---: | ---: | ---: | ---: |
| After Provide, as today | 5 | 5 | 5 MiB | 0 |
| Before Provide | 5 | 0 | 0 | 0 |

A real provider can also pay for compression, vacuuming or a
[pre-backup snapshot](../store/store.go#L1855-L1877).

Keep checking on later ticks while the local upload index is zero, so
changes to the remote ID can be detected. Keep the current fallback on
lookup error.
Extend the [matching-ID test](../auto/backup/uploader_test.go#L68) to count
provider calls, then change the index, delete the object, fail the lookup
and switch leaders. Expect zero calls to `Provide` on a match and a fresh
backup once needed. Treat the ID as the existing skip hint. It cannot verify
contents or distinguish unrelated clusters sharing a destination.

## 4. Offer restores at retained snapshot indexes

An operator who runs a bad migration may want yesterday's last good
snapshot as a standalone SQLite file. For a large database with small
changes, uploading the same full image every few minutes is expensive.
Could rqlite offer more restore points with the same upload budget?

[PostgreSQL's pg_combinebackup](https://www.postgresql.org/docs/current/app-pgcombinebackup.html)
reconstructs a full backup from an ordered chain. rqlite already knows how
to [resolve a base and ordered WALs](../snapshot/snapshot.go#L423) and
[restore them](../snapshot/restore.go). The available resolution is a
published snapshot index. Compaction discards intermediate page versions,
so arbitrary transaction times are unavailable.

**First experiment.** Replay a sequence of snapshot installations in a
private directory. Archive a full base once, then copy only the new
compacted WALs after each installation. Publish a manifest last with the
source lineage, base, ordered file identities, sizes and checksums, and
the actual snapshot index and term.
Reconstruct any selected manifest into a fresh SQLite file and compare it
with a direct restore of that snapshot. Keep the existing single-file
backup option for operators who want to download and open a database.

The live reaper can mutate its base and remove WALs. Copy required files
under a bounded read lock, release it before any remote upload and restart
from a full base if continuity cannot be established. Never hard-link a
mutable base. Test leader changes, interrupted uploads, a missed snapshot,
restore into a new cluster, and deletion of a shared ancestor. A new leader
may have a different physical layout at the same logical index. Require
proof of identical ancestry or start a new chain. Retention must protect
every file referenced by any retained manifest.

Measure bytes copied locally and uploaded, time holding the reaper off,
restore time and the age of the newest **verified** restore point. Frequent
reaps may make fresh bases too expensive. If that happens, try copying
each installed WAL before reaping and keep a separate archive schedule.
Never delay Raft snapshot publication on object storage availability.

## How to compare the experiments

Use a fixed arrival rate on three nodes and include requests that arrived
during stalls. Record the leader's apply pause, time waiting for Bolt,
time to drain the backlog, p99 and p99.9 write latency and failed requests.
Measure read and write bytes per committed command across several reap
cycles, then force the remaining maintenance and time recovery. Separate
logical bytes from device traffic. The [stage gauges](../store/snapshot_metrics.go)
cover successful calls and can be overwritten by the next operation.
Collect one record per attempt, including failures, with the trigger,
snapshot type, index and term when available. A shorter successful pause
can conceal more retries or a growing backlog.
