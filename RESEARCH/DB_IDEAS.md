# Reducing SQLite write traffic and checkpoint stalls

**Start with writer cache spills.** A bulk transaction issued 48 MiB of writes
to produce a 12 MiB WAL in a local test. A larger writer cache eliminated most
of that extra work. For installations that serve large SQL dumps, the second
experiment addresses a different problem. A slow client can make an
incremental snapshot miss its checkpoint deadline.

Both tests used the working tree's `db` package, go-sqlite3 v1.63.0 and Linux
tmpfs. They isolate SQLite behavior. Neither measured Raft latency or physical
disk traffic. The third idea is untested.

## 1. Find bulk transactions that rewrite their own WAL frames

[SQLite can evict dirty pages during a transaction](https://www.sqlite.org/pragma.html#pragma_cache_spill).
If the transaction changes an evicted page again, the bundled SQLite code
(`walFrames` in `sqlite3-binding.c`) can overwrite the earlier frame and
recompute checksums at commit. File size misses those writes. A large
compaction ratio is a separate signal, often reflecting repeated updates
across commits.

I ran [DB.Execute](../db/db.go) against a fresh, checkpointed table with
3,072 rows, each containing an integer primary key, a counter starting at 10
and a 3,072-byte zero blob. Each pass ran `UPDATE t SET v=v+1`. Pages were
4 KiB and synchronous mode was off. I varied only the writer's
[`cache_size`](https://www.sqlite.org/pragma.html#pragma_cache_size) within
each workload and checked every final counter and blob length.

| Workload | Writer cache (KiB) | Writes (MiB) | Final WAL (MiB) | Execute (ms) |
|---|---:|---:|---:|---:|
| Four passes in one transaction | 2,000 | 48.14 | 12.07 | 53.74 |
| Four passes in one transaction | 32,768 | 12.07 | 12.07 | 28.61 |
| Four separate commits | 2,000 | 48.28 | 48.28 | 71.31 |
| Four separate commits | 32,768 | 48.28 | 48.28 | 60.69 |
| One pass | 2,000 | 12.07 | 12.07 | 16.98 |
| One pass | 32,768 | 12.07 | 12.07 | 21.02 |

Each row gives medians of five runs with alternating cache order. Writes are
the change in [process `wchar`](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html)
during Execute. The kernel can combine writes before they reach storage.
The larger cache saved no bytes across separate commits and was slower on
the single pass. This argues for measuring spills before changing defaults.

Borrow the idea of showing write cost alongside execution time from
[PostgreSQL's EXPLAIN WAL](https://www.postgresql.org/docs/current/sql-explain.html).
Sample the writer's [SQLite cache spill and cache write counters](https://www.sqlite.org/c3ref/c_dbstatus_options.html)
via a small driver probe around a whole request, including commit. Report
page counts per request. SQLite can defer several statements' writes to
commit, so assigning WAL bytes to individual statements would be misleading.
Discard samples spanning a connection replacement.

Replay a bulk upsert with secondary indexes and a small autocommit workload
on disk. Try several cache sizes on the
[single writer](../db/DESIGN.md#writer-readers-and-connections) via its
[connection policy](../db/conn_config.go), including replacement writers.
Measure peak RSS, device writes and p99 apply time. Keep the setting optional
if the benefit is confined to large transactions. Increasing every reader's
cache would multiply the memory cost.

## 2. Release the SQL dump's read transaction before a slow download

[Conn.Dump](../db/conn.go#L660) holds one transaction across schema and data
reads to give a consistent export. [Store.Backup](../store/store.go#L1796)
streams SQL to the destination inside that transaction. After a later write,
the client can therefore keep an [older read snapshot](https://www.sqlite.org/wal.html)
alive even while SQLite is idle. A checkpoint that cannot copy all frames
requires another snapshot attempt. The earlier
[checkpoint mode experiment](SNAPSHOT_OPT_IDEAS.md) found that switching to
`FULL` still waited for older readers.

I inserted a row into the WAL, began a dump and blocked its destination on
the first INSERT. I updated the row and called
[CheckpointManager.Checkpoint](../db/checkpoint_manager.go) with a 50 ms
timeout and `io.Discard` for the compacted WAL. In all five direct runs,
SQLite moved one of two frames and returned busy after about 51 ms. Each
retry succeeded after releasing the destination. When I first dumped to a
temporary file and blocked the client while copying that file, all five
checkpoints succeeded on the first attempt. Both paths exported the original
value.

[PostgreSQL held cursors](https://www.postgresql.org/docs/current/sql-declare.html)
preserve results after a transaction ends. Try the same approach with
optional local spooling for SQL backups. A dump spans many queries, so
finishing one table at a time and releasing the reader between tables would
lose consistency. Spool the entire export under one read transaction.
Cap temporary space across downloads, use private files and test cleanup
on disconnect, disk exhaustion and restart.

Compare direct and spooled exports to fast and throttled HTTP clients while
writes continue. Track read transaction lifetime, checkpoint retries, p99
write latency, scratch I/O and time to first byte. Also restore each dump
and check cross-table consistency. If generating the dump dominates, spooling
adds I/O without removing the main delay.

## 3. Start writing dirty WAL pages to storage before the snapshot

The [snapshot timing study](FSM_SNAPSHOT_OPT.md) measured 85 ms on average
inside SQLite. The first question is how much of that time SQLite spends
syncing the live WAL. Trace sync calls by file during checkpoints and separate
the WAL from the main database. Skip this experiment if the WAL sync is cheap.

[RocksDB's `wal_bytes_per_sync`](https://github.com/facebook/rocksdb/wiki/IO)
periodically asks the OS to start writing older ranges of an append-heavy
file. Try a Linux-only background worker issuing
[`SYNC_FILE_RANGE_WRITE`](https://man7.org/linux/man-pages/man2/sync_file_range.2.html)
for each additional MiB, leaving the newest MiB alone. This call can block.
Keep it off the apply goroutine, allow one outstanding hint and drop work
when busy. Keep every existing [SQLite sync and checkpoint](../db/db.go#L556).
The hint provides no durability guarantee and moves no pages into the main
database.

SQLite can reuse the WAL from offset zero or rewrite frames within a
transaction. Reset progress on a [generation change](../db/wal_reset_watch.go),
truncation or swap, and tie the worker's file handle to the database lifetime.
Compare a steadily growing WAL with the repeated-update case above. Reject
the change if it merely shifts stalls into ordinary writes, increases device
traffic materially or delays Raft log syncs on the same volume.
