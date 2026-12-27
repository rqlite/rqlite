# When should the Store snapshot, and what else stalls writes?

**Look for a second latency spike after Raft resumes applying writes.**
Installing a snapshot lets Raft delete old log entries.
That deletion competes with new appends for the same BoltDB writer. If
latency spikes only inside the FSM pause, try moving WAL-triggered snapshots
into gaps between bursts first.

These are proposed experiments in priority order. The [earlier timings](FSM_SNAPSHOT_OPT.md)
cover the pause in [`fsmSnapshot`](../store/store.go#L2640). The working tree
already defers staged WAL finalization to [persistence or release](../store/store.go#L2833-L2886).
Use that version as the baseline and record request arrival, log write, apply
and response times on the same clock. Count failed snapshot attempts too.

## 1. Find out whether trimming the Raft log stalls the next writes

The [Store opens one BoltDB](../store/store.go#L702) for Raft logs and stable
state. After the snapshot sink closes, [Raft computes the range it can discard](https://github.com/hashicorp/raft/blob/v1.8.0/snapshot.go#L195-L260).
The [Bolt adapter](https://github.com/rqlite/raft-boltdb/blob/c08e70f4de48/bolt_store.go#L175-L247)
deletes the whole range in one write transaction. New log batches arriving
during that transaction can queue behind it. A timer ending at FSM snapshot
return misses this delay entirely.

**First experiment.** In a temporary build, time how long `DeleteRange` and
`StoreLogs` wait for the Bolt writer. Record how long each holds the writer
and how much of that time it spends committing. Alternate two kinds of runs.
In one, request a [manual snapshot](../store/store.go#L3136) with normal log
retention after enough appends to force deletion. In the other, retain the
whole log for that snapshot. Control the other snapshot triggers and start
each run from the same state. Compare p99 write latency during and immediately
after persistence, time waiting for the Bolt writer and bytes written per
committed command. Keeping every entry is a short-lived experimental control.

If deletion or general Bolt write amplification is expensive, replay the
same append and truncate trace against a segmented Raft log.
[Consul uses rotating files](https://developer.hashicorp.com/consul/docs/deploy/server/wal)
so it can reclaim entire segments. This would replace the Raft log backend
only. SQLite checkpoint costs would remain. Include segment rotation in the
tail measurements and test conflicting log suffixes, crashes, manual recovery
and migration. Check entry limits early. [rqlite can put a database load in
one command](../store/store.go#L1989), and the [raft-wal design](https://github.com/hashicorp/raft-wal/blob/main/README.md)
describes a default 64 MiB entry limit.

## 2. Request snapshots in the quiet part of a burst

[`runWALSnapshotting`](../store/store.go#L3182) checks the physical WAL length
on a jittered ticker. The [defaults](../cmd/rqlited/flags.toml#L394-L424)
are 4 MiB and a 5 s base interval. A burst can finish just after one check
and the next burst can be in full swing by the time the ticker fires.
[SQLite suggests checkpointing during idle periods](https://www.sqlite.org/wal.html).
In rqlite the scheduling unit is the whole Raft snapshot. A quiet HTTP
endpoint can still have a backlog of committed writes to apply.

**First experiment.** Replay a fixed trace of bursts with varying gaps. On
the leader, request the existing snapshot early when the WAL has crossed
the configured threshold, there are no outstanding writes and the FSM has
caught up with the last committed command. Track [completed applies](../store/store.go#L2583)
because Raft can dispatch work before SQLite finishes it. Use a short quiet
period after the last apply and recheck before requesting. Keep the periodic
check as a fallback and leave Raft's log-count trigger, backups and explicit
requests alone. Avoid duplicate requests for the same progress, including when a
[completed checkpoint leaves a large WAL](../db/checkpoint_manager.go#L237).

Count how many incoming writes overlap the actual pause and measure p99
latency at a fixed arrival rate. Also track snapshots per hour, total I/O,
peak WAL size and a steady-load control. A scheduler that creates more
snapshots can increase total time stalled even if each pause gets shorter.

## 3. Retain enough logs for a slow follower to finish joining

The [default retention calculation](../store/store.go#L536) gives 10,240
entries at the default 8,192-entry snapshot threshold. At a hypothetical
2,000 entries/s that minimum covers about 5.1 seconds of history. A large
snapshot may take longer to install. If a subsequent snapshot trims entries
the follower still needs, the leader can end up sending the database again.

[Consul compares installation time and oldest log age](https://developer.hashicorp.com/consul/docs/manage/scale).
For rqlite also account for the age of the snapshot when transmission starts
and the time spent restoring its WAL chain. Repeated transfers cost both
disk bandwidth and time holding the [snapshot reader lock](../snapshot/store.go#L388).

**First experiment.** Limit one follower's bandwidth while sustaining writes.
At [`InstallSnapshot`](../store/transport.go#L146), record the snapshot index,
leader's first and last retained indexes at start and completion, elapsed
time, bytes and repeat attempts per peer. If a newer snapshot has appeared,
[Raft also needs the log entry at the transferred snapshot's index](https://github.com/hashicorp/raft/blob/v1.8.0/replication.go#L585-L609)
to resume replication. Compare default retention with a count large enough
to include that index through installation. Measure time to catch up,
transfer bytes, leader p99 write latency and disk growth.

Start with an operator warning when the log is likely to run out. Any automatic
extension needs byte and time budgets, coordination with manual overrides and
a fallback to normal transfer. No retention policy can make a follower catch
up if its sustained replay rate is below the write rate.

## 4. Overlap CDC persistence with snapshot preparation

With CDC enabled, [the Store waits for subscribers](../store/store.go#L2656)
before starting the checkpoint. The [CDC service](../cdc/service.go#L441-L540)
can spend this time encoding, compressing and persisting a batch. Borrow the
idea of [explicit consumer progress from PostgreSQL replication slots](https://www.postgresql.org/docs/current/view-pg-replication-slots.html).
Here the required progress is durable coverage by the local CDC queue or
confirmed delivery. Waiting for the webhook itself would tie snapshot speed
to an external service.

**First experiment.** Pause the CDC consumer with several events still in
the [buffered input](../store/store.go#L430), request a snapshot and then
resume it. Check whether a flush arriving on the separate control channel
can finish ahead of those events. Inject a failed FIFO write too. A batch
can release its waiters on error, so a closed channel alone is insufficient
evidence of durability.

Prototype an ordered marker behind all preceding events on the same input.
Start the flush while preparing the snapshot and require explicit success
before publishing it. Track gaps caused by failed batches, account for table
filters and preserve staged WALs if the flush fails after checkpointing.
Crash and restart around the marker and change leaders. Verify every expected
event arrives at least once. Pursue overlap only if subscriber wait is material
and the concurrent disk writes actually shorten the pause.

## 5. Measure how much group commit Raft already achieves

[PostgreSQL can briefly delay a flush](https://www.postgresql.org/docs/19/runtime-config-wal.html#GUC-COMMIT-DELAY)
to let concurrent commits share it. In rqlite the [Raft leader already drains
waiting requests](https://github.com/hashicorp/raft/blob/v1.8.0/raft.go#L906-L933)
and the Bolt adapter commits a batch together. A second batching layer may
simply add delay.

**First experiment.** Collect entries per `StoreLogs` call and syncs per
committed command for 1, 4 and 32 concurrent synchronous writers on three
nodes. Separate single-statement writes from client batches. If batches stay
small and syncs dominate, test [Raft's `BatchApplyCh`](https://pkg.go.dev/github.com/hashicorp/raft@v1.8.0#Config)
in a temporary build. Keep each command's own Raft index, SQL result and
acknowledgment. Compare throughput, p99, memory and behavior during a
leadership change. Buffering can admit a request before the apply timeout
and leave it waiting beyond that timeout. Treat any gain as a reason to
investigate bounded admission with preserved timeout behavior.
