# Reducing snapshot I/O during normal writes and follower catch-up

**Start by varying how often rqlite reaps snapshots.** A large database
with small updates may benefit from avoiding entire checksum scans. This
can complement the [checksum optimizations](AUTOREAP_IDEAS.md). For
clusters that frequently install snapshots, also try releasing the leader's
read lock earlier. A small local experiment confirmed that the lock can
outlive the transfer.

These proposals target background disk contention, space use and recovery
time. None directly shortens the leader's `fsmSnapshot()` call. The ranking
reflects which experiments look most useful to run first. Only the lock
experiment has been tried here.

## 1. Let recovery cost guide how often to reap

The [reaper](../snapshot/store.go#L790) checks the number of snapshot
directories. The [current default is eight](../snapshot/store.go#L30).
A single full snapshot received from another node can already contain
several WALs. The cost of recovering the [resolved chain](../snapshot/snapshot.go#L423)
depends on both the number of WALs and their sizes.

Consider a fixed 10 GiB base and 105 incremental snapshots, each containing
a single 1 MiB WAL. Assume each reap finishes before the next snapshot and
leaves one full snapshot. The [plan executor](../snapshot/plan/executor.go#L171)
reads the whole base once per consolidation.

| Directory threshold | Incrementals per reap | Reaps | Logical reads for base checksums |
| ---: | ---: | ---: | ---: |
| 8 | 7 | 15 | 150 GiB |
| 16 | 15 | 7 | 70 GiB |

These are estimates. Both cases still checkpoint 105 WALs. The page cache
determines how much of the difference reaches the device. Longer chains
also increase the work of [opening every WAL](../snapshot/streamer.go#L255)
and [replaying them on restore](../snapshot/restore.go#L80).

[PostgreSQL uses time and WAL volume](https://www.postgresql.org/docs/18/wal-configuration.html)
to trade checkpoint frequency against recovery work. Here the relevant bytes
are the compacted WALs stored with the snapshot. The live SQLite WAL can be
much larger. Leave Raft snapshot frequency and live checkpointing unchanged.

**First experiment.** Use [`SetReapThreshold`](../snapshot/store.go#L364)
to compare 8 and 16 on repeated updates to a small set of rows, then repeat
with large inserts. Compare device reads per committed write, p99 write
latency, peak disk usage, time waiting in [`Create`](../snapshot/store.go#L268)
and a restart that forces a full restore. Include the cost of the final reap.

If longer chains help only for small updates, try triggering on either
pending WAL bytes or WAL count, whichever reaches its limit first. Choose
both from measured restore times. Keep a separate trigger for superseded
full snapshots and low free space. These are soft limits because active
readers can delay reaping. Preserve manual reap and interrupted plan recovery.

## 2. Release the leader's snapshot reader while the follower restores

[Raft's sender](https://github.com/hashicorp/raft/blob/v1.8.0/replication.go#L299-L354)
defers closing the reader until the install call returns.
[The follower](https://github.com/hashicorp/raft/blob/v1.8.0/raft.go#L1837-L1960)
writes the incoming snapshot and waits for the FSM to restore it before
replying. Until close or the [idle timeout](../snapshot/store.go#L156), the
leader can keep taking snapshots but the reaper waits for the reader.

[Redis closes its RDB file after sending the last bytes](https://github.com/redis/redis/blob/8.0.0/src/replication.c#L1474-L1484).
The useful distinction is between finishing local reads and confirming
remote installation. In [`NodeTransport.InstallSnapshot`](../store/transport.go#L146),
try wrapping the leader's `LockingStreamer` at the input to the compressor
or transport. Close it on clean source EOF. Keep Raft's deferred close for
errors and preserve the response and success checks.

**Local check.** A temporary program sent the [test database and four WALs](../snapshot/testdata/db-and-wals)
through two rqlite transports over loopback. The receiver buffered the
24,863-byte logical stream and withheld its response. After the sender read
EOF, the program tried a manual `Reap()` on the sender.

| Close timing | Without compression | With zstd |
| --- | --- | --- |
| After response | Reader conflict | Reader conflict |
| At source EOF | All four WALs checkpointed | All four WALs checkpointed |

With the normal timing, reaping succeeded after close. In all four trials
the database restored from the stream matched the consolidated database
byte for byte. This exercised the lock and transport with a simulated
receiver. It gives no estimate of the latency benefit on a busy cluster.

**Next experiment.** Extend the [multi-node join test](../store/store_multi_test.go#L1163)
with a slow follower disk. Record the gap from source EOF to response,
how much of it overlaps a waiting reaper, and leader write latency. Drop the
connection after EOF and confirm a retry can open the latest snapshot.
Exercise timeout races and repeated closes. If most waiting happens before
EOF or other readers still hold the lock, this change buys little.

## 3. Avoid writing the base twice on the receiving node

[`FullSink`](../snapshot/sink_full.go) writes the incoming base to the
snapshot store. [`fsmRestore`](../store/store.go#L2915) then extracts
another copy to a scratch file before swapping it into service. On a
filesystem with copy-on-write file cloning, try cloning the installed base
into the scratch file. [PostgreSQL's `pg_upgrade --clone`](https://www.postgresql.org/docs/18/pgupgrade.html)
uses this facility to keep two independently writable copies.

Here the source can be reaped during normal operation. Pin the exact
snapshot through cloning, account for the reader idle timer, verify the
clone against the expected CRC and replay verified private copies of the
WALs in order. A hard link would let replay change the stored snapshot.
Keep the existing sync, swap and fingerprint checks. Fall back to streaming
for unsupported filesystems, separate volumes or generic readers.

**First experiment.** Compare a large base alone and the same base with
seven WALs. Measure bytes written, time until the follower catches up,
and disk allocation and write latency through the next checkpoint and
reap. Copy-on-write can defer costs to those later operations. Force
low-space failures and confirm the original snapshot still restores.

## 4. Reuse matching parts of a returning follower's old base

[Elasticsearch peer recovery](https://artifacts.elastic.co/javadoc/org/elasticsearch/elasticsearch/8.3.3/org.elasticsearch.server/org/elasticsearch/indices/recovery/package-summary.html)
uses the target's file metadata to decide which segments need transfer.
rqlite has one SQLite base file that can change in place during reaping.
Even when whole files differ, many aligned regions might still match.

**First experiment.** Before designing a protocol, compare snapshots from
two nodes offline. Measure matching bytes at the same offset with 64 KiB
and 1 MiB chunks after a short outage, extensive writes and a vacuum.
Count the cost of reading and hashing both bases. Compare the compressed
size of the missing regions plus all WALs and metadata with today's
compressed stream. Drop this idea if scanning costs more than the transfer
time saved on the target network.

Compare this against [retaining more Raft logs](STORE_IDEAS.md#3-retain-enough-logs-for-a-slow-follower-to-finish-joining)
for the same outage. Log retention may avoid a snapshot transfer entirely.
If chunk reuse still looks promising, negotiate support per peer, pin both
source versions and verify each reused chunk against a strong digest
supplied by the leader.
Reconstruct the exact original stream before Raft checks its length and
[`FullSink` checks file CRCs](../snapshot/sink_full.go#L212). Preserve
the leader's snapshot index, term and configuration. Retry with a normal
full transfer on any mismatch. New followers with no prior data should
take the existing path immediately.
