# What does it mean to check the integrity of an rqlite cluster?

**Research note and design proposal · January 1, 2027**

Suppose we have three voting nodes. Two pass an integrity check. One fails.
We have a quorum of passing results. Are we good?

It matters which node failed. If it is the leader, it may be answering
queries right now. If it is a follower, it may be serving local reads or
become the next leader. And what did the other two nodes actually check?
They could each have a perfectly well-formed SQLite database and disagree
about the balance of an account.

**Integrity checking is an operational task.** The simplest useful answer
rqlite can give is what a particular check found on a particular node at a
particular point in its history. A cluster-wide yes or no needs a definition
we haven't supplied.

## How an FTS5 check brought this up

An application creates an external-content FTS5 index over a table that
already contains rows. The application forgets to backfill the index. An
operator asks SQLite to compare the index with the table. SQLite correctly
reports a mismatch. Every disk in the cluster can be healthy.

The surprising part is that SQLite expresses this [diagnostic as an
`INSERT`](https://www.sqlite.org/fts5.html#the_integrity_check_command).
rqlite can therefore commit the command to Raft before any replica learns
the result. SQLite can report the mismatch as `SQLITE_CORRUPT_VTAB`, the
same code it uses for genuine virtual table corruption. On the replicated
write path, [rqlite treats that error as fatal](../db/db_errors.go).
Every voter can quarantine itself over the same missing backfill.

Our first instinct was that the check is deterministic. If every replica
has the same documents and the same incomplete index, shouldn't every
replica report the same failure? Yes. The difficulty is that **the check
is meant to find problems that may exist on only one replica**. Assuming
identical inputs rules out one of the most interesting cases.

We can detect the command inside FTS5. Why not let it run and pass any
error back to the caller? The comparison itself needn't change a single
row to affect what gets written. Consider a transaction that inserts an
unrelated row and then checks the index. If only one replica finds a
mismatch, treating it as an ordinary statement error makes that replica
[roll back the insert](../db/conn.go) while the others commit it. We have
turned a difference in an index into a difference in application data.

## Four questions hiding in one word

| Question | Evidence that helps answer it |
| --- | --- |
| Is this SQLite database structurally sound? | A named SQLite check against a specific database image, within the limits of that check. |
| Do the data satisfy the relationships we expect? | An external-content index comparison, a foreign key check, or an application-specific invariant. |
| Do the replicas contain equivalent logical data? | A comparison of the same logical state at a common applied Raft index in the same history. |
| Which commands did the cluster commit, and in what order? | Raft's replicated log and commitment rules. |

Raft uses a quorum to make decisions about history. It doesn't collect a
vote on the SQLite results of executing each command. Even a linearizable
read can faithfully return a value from a damaged leader. The leadership
check establishes who can serve the read. It doesn't validate the value.

Consider how little we can conclude from the number of passing results
alone, even if all three nodes ran the same check.

| A (leader) | B | C | What an operator should consider |
| --- | --- | --- | --- |
| Pass | Pass | Pass | All three passed this check. Their rows could still differ. |
| Pass | Pass | Finding | Investigate C and whether it serves reads. A and B passing doesn't establish that either is a suitable recovery source. |
| Finding | Pass | Pass | The same number passed, but the leader's answers are now in question. |
| Finding | Finding | Pass | C may be behind. Establish what it has applied before considering recovery from it. |
| Finding | Finding | Finding | Compare the findings. A shared application mistake such as the missing backfill could explain all three. |
| Pass | Pass | Unavailable | We have no result for C. A timeout tells us nothing about its database contents. |

## A small operational contract

1. **Check the named node.** Never silently forward a local diagnostic to
   the leader. Checking the leader means explicitly selecting it and
   recording which node actually ran the check.
2. **Identify the view.** Report the node ID, check and options, time,
   and the applied index associated with the database image if known.
   A status request just before or after a long scan cannot establish
   that index. Say when it is unknown.
3. **Distinguish findings from execution failures.** A completed check can
   report problems. A check that could not finish leaves an open question.
   Preserve the details in either case. The existing
   [`DB.IntegrityCheck`](../db/db.go) already makes this distinction.
4. **Keep the result out of replicated transaction control.** For the
   specific FTS5 issue we propose [rejecting explicit integrity checks on
   replicated writers](FATAL_ERRORS.md#supplement-on-blocking-fts5-integrity-checks-on-replicated-writers)
   before comparison. The proposal preserves fatal handling for genuine
   apply failures and requires compatible replay of historical entries.

There is a practical way to start today. For a running node, request a
binary backup directly from that node using [`/db/backup?noleader`](../http/service.go).
By default a follower can forward a backup request to the leader. Without
that distinction an operator could contact three nodes and check three
copies from the same leader. Label each copy with its source and run the
appropriate SQLite checks offline. A finding describes the copy examined.
The live database may have advanced since it was taken.

## How much of this should rqlite own?

It is tempting to add a cluster-wide check, coordinate a common read
point, compare replicas, choose an authoritative copy and repair the
others. Each step introduces a new decision. What happens if a node is
behind, membership changes mid-check, or the only passing copy predates
an acknowledged write?

Replica comparison is a worthwhile separate research problem. Even at
the same applied index, equivalent SQLite databases can have different
page layouts. A checksum of the database file answers a different
question from a comparison of logical contents.

Keeping rqlite lightweight is a design goal. We can start with local
checks and let operators collect and interpret the results. If checking
every node becomes common, a client can gather the individual reports
without inventing a majority verdict. We can leave automatic repair and
the choice of a recovery source outside that operation.

The test for a useful diagnostic is simple. **Can the operator tell which
database was examined, what was checked, and what remains unknown?**
