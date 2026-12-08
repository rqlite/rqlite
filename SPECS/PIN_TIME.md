Issue: https://github.com/rqlite/rqlite/issues/3103

# Background
rqlite performs _statement-based replication_. This means that every SQL statement is usually stored in the Raft log exactly in the form it was received. Each rqlite node then reads the Raft log and applies the SQL statements it finds there to its own local copy of SQLite.

But if a SQL statement contains a [non-deterministic function](https://www.sqlite.org/deterministic.html), this type of replication can result in different SQLite data on each node -- which is not meant to happen. For example, the following statement could result in a different SQLite database on each node:
```
`INSERT INTO datetime_text (d1) VALUES(datetime('now'))`
```
This is because `now` is evaluated by each node independently, and `now` will probably return a different value on each node.

## How rqlite currently solves this problem
An rqlite node addresses this issue by parsing certain non-deterministic functions and _rewriting_ the SQL statement with their results before writing it to the Raft log. The rewritten statement is then applied to the SQLite database as usual. To ensure determinism, rqlite rewrites any statement containing [SQLite date and time functions](https://www.sqlite.org/lang_datefunc.html) before it is added to the Raft log. Specifically, it replaces occurrences of `now` with the current time at the moment the node receives the request containing the statement. This guarantees that the version stored in the Raft log remains constant.

## Problems with the current approach
It's brittle. The code that walks the parsed SQL doesn't catch all cases that use non-deterministic time functions. This has been a source of bugs.

rqlite doesn't currently rewrite parameters for non-deterministic functions when those parameters are passed as part of a <i>Parameterized Query</i>.

rqlite only rewrites functions that are evaluated when the statement itself runs. Some statements instead store an expression in the database schema, and SQLite evaluates that expression later. The most common example is a column default:
```
CREATE TABLE foo (id INTEGER PRIMARY KEY, created DATETIME DEFAULT CURRENT_TIMESTAMP);
INSERT INTO foo (id) VALUES (1);
```
The `CREATE TABLE` statement is replicated exactly as written, which is what you want -- rewriting it would fix the default to the moment the table was created. But the `INSERT` doesn't mention `created`, so there is nothing for rqlite to rewrite. Instead, each node fills in the default itself, using its own clock, when it executes the `INSERT`. As a result, the value of `created` for that row may differ slightly from node to node.

# Solution

There is a different approach which will address all of these problems, and allow us to stop rewriting the SQL. The key is that the SQLite driver on which rqlite is built supports pinning the current time via a VFS. This VFS is activated by calling RegisterClockVFS() on the SQLite driver. Once registered, the write connection inside the db/ package can be opened with this VFS. The read connections remains as they are. From then on the write connection can use Pin() and Unpin(). Review the file sqlite3_vfs_clock.go for full details, but the key functions are:

- func RegisterClockVFS(name string) (*ClockVFS, error)
- func (v *ClockVFS) Pin(t time.Time)
- func (v *ClockVFS) Unpin()


The design is as follows.

When the HTTP package parses the request, it returns Statements. These Statemets have a Timestamp field. This field should be set using the clock running on the node performing the parsing. The Statements are stored in a Raft log as normal. Then, in the db/ package as part of Execute handling, the time for the write connection is pinned using the timestamp associated with the Statement. Once the statement executes, the time is unpinned. If there are many SQL statements in the request this Pin/Unpin is performed for each statement, to match what SQLite itself does.

If the timestamp field is zero, then no pin/unpin takes place.

Today rqlite also supports disabling time-related rewriting of SQL statements. This should continue to work, but is done by not setting the `pin_time` field of the Request which carries the Statements.

# Decisions

These were settled while planning the implementation.

## Stamping and pinning are separate
- A Statement is always stamped. Whether its timestamp is used is a property of the Request which carries it, held in the Request's `pin_time` field. The field is set from the URL query parameters when the Request is built, just as `transaction` is.
- This keeps the data model apart from the API. A Statement is the same whatever the query parameters were, and the choice the client made is recorded in one place.

## Which time a Statement gets
- The request parser stamps every Statement as it creates it. A Statement which the HTTP layer creates without the parser, from a body of SQL text, is stamped when it is created.
- Each Statement gets its own reading of the clock, even when many Statements arrive in one request. This matches SQLite, which reads the clock anew for every statement it runs, in a transaction or not. To be precise, SQLite reads it at most once per call to `sqlite3_step()`, and a write completes in a single call.
- The timestamp is stored in nanoseconds, but SQLite works in milliseconds, so the pinned time is the timestamp truncated to the millisecond.
- The Store never stamps a Statement.

## Which Requests are pinned
- `/db/execute`, `/db/request`, and `/db/load` when it is given SQL text, set `pin_time` unless `norwtime` is given. None of them rewrites time in the SQL any longer. `noparse` has no effect on any of this.
- Queued writes are always pinned, and `norwtime` is ignored for them. Statements from many HTTP requests are written to the Raft log as a single Request, so there is no place to record what each HTTP request asked for. `transaction` is already ignored for queued writes for the same reason. This is a change in behavior.
- `/db/query` is not changed in any way, at any consistency level, and never sets `pin_time`. Its Statements are stamped when they come from the request parser, but the timestamps are not used.
- The time-rewriting code, its unit tests, and `/db/sql` are left as they are. So is the rewriting of `RANDOM()`.

## Pinning
- A Statement is pinned only if its Request has `pin_time` set, the Statement has a timestamp which is not zero, and it runs on the write connection. A Request written to the Raft log by an earlier release has neither, so it is executed as it always was.
- This includes a `SELECT` which is part of a `/db/request` that goes through the Raft log.
- When rqlite commits a transaction, it uses the same clock setting as the last Statement it executed. SQLite can still write rows during commit, for example when FTS5 flushes its index and fires a trigger.
- If the SQL text of one Statement contains several SQL statements, they all run under the same pinned time.
- Each open database registers its own clock VFS, and unregisters it when closed. A pinned time is seen by every connection opened with the VFS, so a VFS shared by the whole process would let one node's pin be seen by another node running in the same process, as happens during unit testing.
- The query log measures how long a statement took using the Go clock. SQLite measures it by reading the same clock which is pinned, so while a time is pinned SQLite reports that every statement took no time at all.

## Local time
- Pinning sets what the current time is. It does not set the time zone of a node. The `localtime` and `utc` modifiers convert a time using the time zone the node's operating system is set to, so nodes set to different time zones store different values for the same statement. This was also the case when time was rewritten.
- This is documented, and nothing more. The SQL parser could find these modifiers when they are written in the SQL, but not when they are passed as parameters, built when the statement runs, or sent with `noparse`.

## Upgrades
- A node running an earlier release ignores both the timestamp and `pin_time`. If a cluster is running a mix of releases, the earlier nodes evaluate time functions using their own clocks, and since the SQL is no longer rewritten, their data may differ. This is accepted.
