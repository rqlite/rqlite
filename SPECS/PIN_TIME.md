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

Today rqlite also supports disabling time-related rewriting of SQL statements. This should continue to work, but is done by simply not setting the timestamp field.

# Testing

There is a new test in the store/ package called Test_MultiNode_TimePinned. It currently fails. It will pass once the ExecuteRequest object has the timestamp field set as needed, and the design above is implemented. That is the first definition of done.

There are other unit tests in the codebase related to time rewriting. Leave them in place for now.
