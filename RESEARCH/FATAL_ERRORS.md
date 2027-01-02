# Fatal SQLite errors, node quarantine, and cluster recovery

**Research and design proposal · December 30, 2026**

**Recommendation.** Keep statement-based replication. Preserve the rule that a node must stop applying writes when it cannot establish that its database agrees with the other replicas. Make that failure persistent, visible, and recoverable. Give operators a simple retry after fixing the cause, and an offline way to reconstruct a cluster when replaying a committed command prevents every node from starting.

**Implementation status.** The code reviewed includes [PR #3245](https://github.com/rqlite/rqlite/pull/3245) and SQLite driver v1.67.0. The [changelog](../CHANGELOG.md) lists the AUTOINCREMENT fix under unreleased v10.11.2. Today a fatal apply error terminates the process. The quarantine files, diagnostic mode, retry protocol, recovery options, and command-line flags below are proposals. The existing [lost-quorum procedure](https://rqlite.io/docs/clustering/general-guidelines/#dealing-with-failure) remains the published procedure.

## Decisions at a glance

| Situation | Recommended response |
| --- | --- |
| SQLite identifies a deterministic statement failure unambiguously | Report the error to the caller and preserve normal batch and transaction behavior. |
| The cause could be local to one replica | Stop using that replica immediately. Preserve its state for diagnosis. |
| A healthy quorum remains | Repair and retry the node, or replace it from the healthy cluster. |
| Multiple nodes stopped on the same entry | Compare their records. Fix the cause or upgrade and retry the original history first. |
| No quorum can be restored and replay repeatedly fails | Preserve all originals. Reconstruct one new node offline at an explicit recovery boundary. Join fresh nodes after validation. |

The design goal is that no supported sequence of SQL statements should take a healthy cluster offline. Quarantine limits the consequences of failures we have yet to classify. It cannot keep the cluster available if the same command stops a majority of voters.

For the proposed operator workflow, start with [quarantine](#3-proposed-quarantine-design), [operator procedures](#4-operator-procedures), and [offline recovery](#5-offline-recovery-without-editing-raft-history). For planning, see the [design alternatives](#6-longer-term-design-alternatives) and [delivery sequence](#7-proposed-delivery-sequence).

## 1. How a SQL error becomes a cluster outage

rqlite normally replicates statements. The leader submits a request to Raft, Raft commits the entry, and each replica executes the SQL against its local SQLite database. [HashiCorp Raft's FSM contract](https://github.com/hashicorp/raft/blob/v1.8.0/fsm.go#L15-L22) calls for deterministic execution. By the time SQLite reports a write failure, the command is already committed. Returning a response from `Apply` completes the invocation. It cannot reject the commitment or ask Raft to retry the entry.

1. [The DB classifier](../db/db_errors.go#L91) uses `errors.As` to find a SQLite error, including a wrapped one. It promotes selected primary codes to `*db.FatalError` unless it recognizes a deterministic exception. Cleanup can also surface a fatal error.
2. [Execute and Request](../db/conn.go) stop the batch on fatal errors. Ordinary SQL errors remain in the statement results. In a transaction the batch stops and rolls back. Outside a transaction it normally continues, subject to the request's rollback policy.
3. [CommandProcessor.Process](../store/command_processor.go#L48) propagates fatal application errors for both kinds of write command. [Store.fsmApply](../store/store.go#L2550) exits to prevent divergence. Ordinary read-only query errors have a separate policy.
4. On restart, restoring a snapshot and replaying the committed suffix can reach the same command again. The [manual recovery path](../store/state.go#L211) also uses the command processor and stops on fatal errors.

| Node A | Node B | Node C | Interpretation |
| --- | --- | --- | --- |
| Success | Success | Success | Expected case. Equal return codes alone do not prove identical data. |
| Constraint | Constraint | Constraint | An ordinary statement failure under the same application state. |
| Success | Disk full | Success | B cannot safely continue. A and C can still make progress. |
| FULL | FULL | FULL | All may have exhausted IDs, or all may have exhausted storage. |
| CORRUPT | CORRUPT | CORRUPT | A shared application mistake, pre-existing damage, and genuine storage failures are all possible. |

A quorum protects against independent node failures. Adding replicas offers little protection against a committed command that makes every replica exit. Even a command intended only to inspect the database can have this effect if SQLite exposes it as a write.

### What the production history tells us

rqlite has more than twelve years of operational history. The specific exit policy is considerably younger. [PR #2829](https://github.com/rqlite/rqlite/pull/2829) introduced fatal error classification and [PR #2831](https://github.com/rqlite/rqlite/pull/2831) made the node exit on these errors in v10.4.0 on September 29, 2026. Earlier versions could return a SQL error where a later version would exit. A local failure that allowed a replica to diverge could also have been difficult to observe.

The December 28 [test change](https://github.com/rqlite/rqlite/commit/da90339b) used AUTOINCREMENT exhaustion as a convenient substitute for disk exhaustion. Two days later the [classification fix](https://github.com/rqlite/rqlite/commit/c9657fc6) separated them. The test identified a real SQLite error but encoded the wrong operational consequence.

These cases came to attention through agentic testing. We have no estimate of their production frequency and cannot rule out earlier incidents. Roughly three months of exposure to the exit policy is a poor basis for estimating the risk from twelve years of deployments. The evidence warrants fixing known cases and providing recovery tools. It does not establish a need to replace the replication architecture.

## 2. Two different kinds of SQLite failure

### AUTOINCREMENT exhaustion has a precise cause

An explicit insert of the maximum signed 64-bit ROWID can succeed. The next request for an automatically assigned ID can fail even after the maximum row has been deleted. SQLite retains the committed high-water mark in `sqlite_sequence`. See [SQLite AUTOINCREMENT](https://www.sqlite.org/autoinc.html).

```sql
CREATE TABLE data(id INTEGER PRIMARY KEY AUTOINCREMENT);
INSERT INTO data VALUES (9223372036854775807);
INSERT INTO data DEFAULT VALUES;
```

In the original driver, both this error and a database unable to grow because of `max_page_count` produced primary code 13, extended code 13, errno 0, and the message `database or disk is full`. SQLite's Unix write path can clear the stored errno when returning FULL. The driver's [lastError](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3.go#L1206) only collects system errno for CANTOPEN and applicable IOERR errors.

The fork's [OP_NewRowid](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L103835) knows exactly when AUTOINCREMENT cannot choose a larger ID. The [driver change](https://github.com/rqlite/go-sqlite3/commit/995d2044e41d98a56b31f288cb1d116cd99cc6ec) gives that branch a distinct message and code. The low eight bits retain `SQLITE_FULL`. The fork uses `0x5251` (ASCII RQ) as the extension. This is a private value, with no upstream reservation.

```c
#define RQLITE_FULL_AUTOINCREMENT (SQLITE_FULL | (0x5251 << 8))
```

```go
var ErrFullAutoincrement = ErrFull.Extend(0x5251)
```

The resulting extended code is 5394701. [classifyError](../db/db_errors.go#L114) exempts only the matching primary and extended code pair. All other FULL errors retain the fatal policy, including the separate ordinary ROWID allocation path that exhausts 100 random candidates. A build using an unpatched system SQLite cannot identify this exception from plain FULL.

Preserving the primary code keeps SQLite's [transaction error behavior](https://www.sqlite.org/lang_transaction.html#response_to_errors_within_a_transaction). A second [change in sqlite3VdbeHalt](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L92509) lets a statement rollback error take precedence over the new extended code. Injecting a write failure at SQLite fault point 203 showed why this matters. The first prototype retained the row ID error. With the additional check SQLite surfaced `SQLITE_IOERR_WRITE` (10 / 778).

#### Alternatives considered

| Approach | Assessment |
| --- | --- |
| Dedicated extended code | Implemented. Preserves structured errors, requires no additional SQL, and covers triggers and multi-row statements. Carry the small patch and regression test across driver upgrades. |
| Dedicated error message only | Small patch, but correctness would depend on matching text. Structured codes would remain ambiguous. |
| Return CONSTRAINT_ROWID or TOOBIG | Misstates the failure and may change rollback behavior. |
| Inspect the SQL or `sqlite_sequence` | An unrelated table can be exhausted. An UPDATE can change the largest ID without advancing the sequence. Rollback can erase evidence, and an explicit ID can still hit a real capacity limit on the same table. |
| Record failures in a VFS or examine errno | Can identify some I/O failures. The pager and other SQLite subsystems can return FULL without a failed filesystem write. |
| Request an upstream extended code | Worth pursuing. If adopted, support the upstream value and plan compatibility with the fork's existing value. |

#### Verification

A temporary DB test exercised six ways to exhaust AUTOINCREMENT and one storage control, across WAL on/off, transaction on/off, and Execute/Request. All 56 combinations passed with the fix. The 48 exhaustion cases covered direct insertion, deletion of the maximum row, a trigger, RETURNING, an UPDATE to the maximum ID, and a multi-row insert. The eight capacity cases used an explicit lower ID and a large blob on an exhausted table with capped growth. All eight remained fatal. The tests checked batch continuation and rollback. They did not fill a host disk or run a live cluster.

The permanent [DB regression tests](../db/db_errors_test.go#L39) cover continued execution after exhaustion and fatal handling of a page limit. The [store tests](../store/command_processor_test.go#L93) use an intentionally damaged internal FTS5 index to exercise fatal application and recovery failures.

### FTS5 can detect a mismatch without knowing its cause

SQLite leaves maintenance of an [external-content FTS5 index](https://www.sqlite.org/fts5.html#external_content_table_pitfalls) to the application. Adding an index to an existing table without backfilling it, or missing an UPDATE trigger, is an ordinary application mistake. Direct modification of SQLite's internal FTS5 shadow tables is a separate case.

**Reproduction for an isolated test database only.** Running this through a live rqlite write endpoint can interrupt the cluster.

```sql
CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO docs VALUES (1, 'hello');
CREATE VIRTUAL TABLE ft USING fts5(body, content='docs', content_rowid='id');
INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1);
```

The [FTS5 integrity-check command](https://www.sqlite.org/fts5.html#the_integrity_check_command) uses an INSERT. With rank 1 it compares the index against the external table. Rank 0 checks internal consistency only for this kind of table. In the driver, [fts5SpecialInsert](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L269037) invokes [sqlite3Fts5StorageIntegrity](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L272464). Missing or invalid document sizes, token counts, totals, row counts, and [checksum differences](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L266362) can all produce 11 / 267. Internal structural damage and other virtual table modules can report the [same extended code](https://www.sqlite.org/rescode.html#corrupt_vtab).

The local DB tests reproduced both cases on Execute and Request. All four rank-1 checks raised `*db.FatalError`. A missing backfill produced a generic malformed-image message. Changing an indexed word without updating the index produced a checksum mismatch. Rank 0 passed in these examples. After `INSERT INTO ft(ft) VALUES ('rebuild')` the rank-1 checks passed in the isolated tests. Rebuilding an index is appropriate only after verifying the source content and fixing its maintenance. These tests did not demonstrate that every occurrence of 267 is repairable.

| Option | Trade-off |
| --- | --- |
| Exempt all `ErrCorruptVTab` errors | Reject. Genuine local corruption during a write could be ignored. |
| Add a code for external-content mismatch | Useful diagnosis. Even a precise mismatch can result from damage on one replica. The code alone cannot justify continuing. |
| Restrict external comparison on replicated writers | A small driver guard could reject the external-content command with an ordinary SQL error before inspecting the index. Check the decoded command and effective rank at FTS5 dispatch, including parameters and triggers. Keep internal checks and rebuild available. This restricts a documented feature. |
| Disable external-content FTS by default | Prevent new dependencies on application-maintained indexes. A full ban also requires a policy for existing databases, imports, and historical log entries. See the proposal below. |
| Provide a separate diagnostic operation | Run comparisons on an isolated backup or database copy outside the replicated write path. Report the source node and snapshot position. Do not redirect arbitrary INSERTs to a reader. |
| Retain the current policy | Preserves conservative corruption handling. Document the availability risk and how to check a copy until a mitigation is available. |

**Recommendation.** Keep 267 fatal. For the reported failure, see the [supplement on blocking FTS5 integrity checks](#supplement-on-blocking-fts5-integrity-checks-on-replicated-writers). The broader option below also restricts which tables applications can create.

### Option to disable external-content FTS by default

The narrow guard covers the reported integrity check. A broader policy would remove the need to find every operation that can expose an inconsistent external index. The trade-off is losing a supported SQLite feature that lets applications keep a single copy of their text in a regular table. We have no usage figures. Publish the change and migration instructions before enabling it. Defer a public opt-in flag until users demonstrate a need.

#### Scope and detection

| Table definition | Proposed behavior |
| --- | --- |
| `fts5(body)` or `fts5(title, body, author UNINDEXED)` | Allow. SQLite stores the document and maintains the index. |
| `fts5(body, content='')` | Allow. An empty content option selects contentless storage. |
| `fts5(body, content='docs', content_rowid='id')` | Reject. A non-empty content option selects external content, even when `content_rowid` is omitted. |
| `fts4(body, content='docs')` | Reject under the same policy. Preserve ordinary and contentless FTS4 and ordinary FTS3. |

For an inventory, inspect the virtual table definitions in [sqlite_schema](https://www.sqlite.org/schematab.html). Text searches can miss quoted names or unusual whitespace and can match comments or column names. The [SQLite authorizer](https://www.sqlite.org/c3ref/c_alter_table.html) supplies the table and module names for `SQLITE_CREATE_VTABLE` but omits the module arguments. Enforce the policy using the parsed SQLite configuration. Leave rqlite's existing PRAGMA and ATTACH authorizer intact.

#### Driver implementation

1. Add a connection-scoped policy in the bundled driver, disabled by default for other driver users. A proposed `SQLiteConn.SetExternalContentPolicy` could store the mode using the same [SQLite client-data mechanism](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3_seeded_random.go#L186) as seeded randomness. Have the bundled C code consult it through a fork-specific hook. Reject unsupported builds at activation if the driver cannot enforce the policy.
2. In [fts5InitVtab](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L267607), after successful parsing and assignment of the configuration to the virtual table, check `pConfig->eContent == FTS5_CONTENT_EXTERNAL`. For creation only, also require `bCreate`. Set a clear error such as `external-content FTS5 tables are disabled in rqlite` through `pzErr`, set `rc = SQLITE_ERROR`, and use the existing cleanup path before opening the index or storage. Preserve any genuine allocation failure.
3. [FTS4's content option](https://www.sqlite.org/fts3.html#the_content_option_) is handled in the shared [fts3InitVtab](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L200580). After option parsing, before looking up content columns, check `isFts4 && zContent && zContent[0]`. For creation only, require `isCreate`. Use the module's normal error and cleanup path. FTS3 does not parse this FTS4 option. The observed rank-1 failure was tested in FTS5 only.

#### Rollout and replay

**Start by rejecting new external-content tables.** Existing tables remain usable and subject to the original mismatch risk. This gives operators time to migrate. For example, copy the document IDs and text from the authoritative source into a standard FTS5 table using `INSERT INTO new_ft(rowid, body) SELECT id, body FROM docs`. Update queries and write paths, retire obsolete triggers, verify search results, then drop the old index. Keeping both copies of the text requires maintaining both going forward.

- Add a versioned policy field to the replicated [Request](../command/proto/command.proto#L48). Zero must preserve legacy semantics for old entries. The leader sets the policy before marshaling [Execute](../store/store.go#L1499) and [Request](../store/store.go#L1723), including forwarded, queued and bulk writes. Override any caller-supplied value. Apply the recorded policy on the actual writer connection before preparation and through commit or rollback in [both DB paths](../db/conn.go). Restore the prior state before reuse. Treat failure to enforce a required policy as an apply failure.
- Use the same policy during normal apply, restart, snapshot catch-up and [offline replay](../store/state.go#L211). A blanket local ban during replay could reject an old CREATE that succeeded on other replicas. An older binary can ignore a new protobuf field. Gate activation on support from every replica, including non-voters, and prevent incompatible joins or downgrades while restricted entries can be replayed.
- **For a full ban**, require migration of existing external tables before activation. Validate the schema at a coordinated boundary with writes paused. Check incoming database images before accepting loads, bootstraps or restores. Validate snapshot contents against the policy in effect at their index and replay older history under its original rules. A creation guard alone cannot catch tables imported in a database file.
- A strict mode can reject both `xCreate` and `xConnect` on fresh writer and reader connections. SQLite can reuse a connected virtual table across statements. Reopen connections and discard cached statements at the transition. Rejecting `xConnect` can also prevent dropping or migrating an existing table, which is why migration must precede activation. Preserve an offline migration route.
- If demand warrants a later `-allow-external-fts` flag, use it to select a coordinated cluster policy for future work. Record transitions durably, include the active policy in snapshots, and ensure a leadership change cannot silently reverse it. Keep genuine corruption fatal in every mode.

Test standard, contentless and external definitions, quoted options, rollback on rejection, pooled connection reuse, existing indexes, imports, mixed versions, leader changes, and replay across the activation boundary. Verify a denied CREATE leaves no shadow tables. A full ban removes this source of application-maintained inconsistencies. Direct damage to shadow tables and unrelated virtual table errors remain possible.

## 3. Proposed quarantine design

**Quarantine is automatic. Changing committed history requires an operator decision.** A quarantined node keeps its administrative HTTP interface available while its database and Raft services are offline. The common case should require no new service, external tool, or knowledge of BoltDB.

```text
Startup
  ├── No quarantine record ───────────────────────► Normal startup
  │                                                    │
  │                                            Fatal apply failure
  │                                                    │
  │                                           Fence and persist
  │                                                    │
  └── Marker or interrupted recovery ────────────► Diagnostics only
                                                       │
                           ┌───────────────────────────┼─────────────────────┐
                     Repair and retry           Replace from peers    Offline recovery
                     Original history           Healthy quorum        New single node
```

### Persistent record

Use the existing `raft/` recovery directory under the data directory. The Raft log itself lives at `<data-dir>/raft.db`. The proposed `raft/quarantine.json` belongs beside the existing recovery README and `peers.json`. The following example uses illustrative indexes and an abbreviated fingerprint.

```json
{
  "version": 1,
  "incident_id": "node1-12-103",
  "node_id": "node1",
  "time": "2026-12-30T16:42:31Z",
  "rqlite_version": "10.11.1",
  "sqlite_version": "3.55.0",
  "reason": "fsm_apply_failure",
  "error": "database disk image is malformed",
  "sqlite_error": {
    "code": 11,
    "extended_code": 267,
    "system_errno": 0
  },
  "raft": {
    "index": 103,
    "term": 12,
    "last_successful_apply": 102,
    "commit_index": 106,
    "last_log_index": 108,
    "snapshot_index": 95,
    "entry_fingerprint": "sha256:…"
  },
  "command": {
    "type": "execute",
    "statement_count": 1,
    "failed_statement": 0,
    "transaction": false
  }
}
```

- Record the first failure. Include the build, node identity, time in UTC, error class, sanitized message and available OS and SQLite codes. Distinguish normal FSM application, startup replay, and manual reconstruction. A failure during manual replay alone does not prove the entry was committed.
- Capture the actual failing index and term from the entry. Record the previous successful FSM position separately from the last mutation, local log tail, latest snapshot, and observed commit index. Use null or omit unknown values. Never infer commitment from file length or the last stored entry.
- Define a stable fingerprint over the entry type and exact stored command bytes. Check the index and term separately. Matching fingerprints identify a command. They say nothing about the equivalence of the prior databases.
- Include the zero-based statement position only when known. A commit or cleanup failure may have no unique statement. Record the phase and whether the request was a batch. Extend internal error reporting to carry this context without parsing SQL or error text.
- Keep the record bounded and owner-readable. Exclude raw SQL, bound values, and unrestricted driver messages from logs and status by default. Allow an operator with local access to inspect the original entry explicitly. The file should direct the operator to the recovery instructions.

### Persisting a failure when storage is unhealthy

1. Stop admitting work immediately. Quarantine must take effect even if writing the record blocks or fails.
2. During healthy startup, allocate and sync a small reserve on the same filesystem, for example 64 KiB in `raft/quarantine.reserve`. A sparse file reserves no usable space. Release it if the marker cannot be created because the disk is full.
3. Write a restrictive temporary file, sync it, atomically rename it, and sync the parent directory where supported. Preserve the initial evidence and record subsequent attempts separately. Use the [filesystem helpers](../internal/fsutil/fsutil.go) where applicable.
4. Treat a partial marker, unsupported version, unreadable file, ambiguous existence check, or interrupted retry as a reason to enter diagnostics. Only definite absence of quarantine state permits normal startup.
5. If persistence is impossible, stop application anyway and log a high-priority warning to stderr and available monitoring. A reserve cannot fix a read-only filesystem, failed device, or exhausted metadata. No on-disk design can promise persistence in that case. A supervisor may still encounter a restart loop. Document how to stop it and preserve the data directory.

Do not add a synchronous disk write to every successful Raft application. The proposed marker adds durable work on failure and a bounded check at startup.

### Startup and service behavior

Check the marker in [rqlited startup](../cmd/rqlited/main.go#L70) after resolving the data directory and before starting the internode mux, discovery, extensions, CDC, auto-restore, or [Store.Open](../store/store.go#L460). Start only a limited HTTP service with the normal TLS, authentication, authorization, and bind settings. If that service cannot start securely, report the failure locally and keep the database offline. Gate direct Store startup as well so an alternate entry point cannot bypass quarantine.

**Do not instantiate Raft on a quarantined restart.** Never process a stray `peers.json`, start an automatic restore, or interpret an empty database as a request to bootstrap a new cluster. A conflicting recovery instruction requires explicit resolution.

| Interface or activity | Quarantined behavior |
| --- | --- |
| Authorized `/status` and metrics | Available without consulting a live Store. Expose quarantine state, time, failure reason, index and recovery guidance. |
| `/readyz` and `/readyz?sync` | HTTP 503. Keep load balancers away. |
| `/readyz?noleader` | HTTP 200 while diagnostics are serving. Preserve the existing [liveness convention](https://rqlite.io/docs/guides/monitoring-rqlite/). |
| Reads, writes, queued writes, forwarding, load, boot and backup | Reject with HTTP 503, including reads at level none. Never accept a write into the queue or proxy it. |
| Raft, peer service, discovery, join and bootstrap | Offline. No votes, leader election, replication, log application, or membership requests. |
| Snapshots, compaction, maintenance, automatic backups and restores | Disabled, including the shutdown snapshot and automatic removal on shutdown. Preserve recovery evidence. |
| CDC | Suspend delivery and retain durable state for reconciliation. Never enqueue events from the failed application. |

A quarantined voter remains in the configured voter count until the healthy cluster changes membership. Going offline does not lower quorum. Existing reaping settings may cause a healthy leader to remove an absent node later. Check actual membership before rejoining.

A useful startup message would fit in a few lines.

```text
NODE QUARANTINED   node1   2026-12-30T16:42:31Z
Failed applying Raft index 103, term 12. SQLite 11/267.
Database offline. Raft stopped. Administrative HTTP available.
See raft/quarantine.json and raft/README for recovery options.
```

### Entering quarantine during an active apply

**First release — persist and exit.** Fence the node, capture the failure, persist the marker, and terminate through the fail-stop path. On the next start, a supervisor brings up diagnostics automatically. An unsupervised deployment needs one manual restart. This keeps a potentially damaged process out of service with a small change to the current design.

**Later option — stay alive.** Transition directly into diagnostics. Shut down the Raft transport, stop the queue and background activity, and wait for Raft shutdown from outside its own FSM callback. The callback must never wait for the shutdown of its own goroutine. Account for buffered apply requests, outstanding client futures, in-flight snapshots and existing HTTP or cluster requests. If orderly isolation fails, fall back to persist and exit.

Both approaches require care in [fsmApply](../store/store.go#L2550). The current outer defer updates the FSM index and signals waiters. An inner defer can enqueue CDC events before the fatal check runs. Make successful application a prerequisite for both actions. Do not report success for the failed entry or any later queued entry. Block new snapshot publication and prevent reuse of an unverified live database. [Store.Close](../store/store.go#L924) normally attempts a snapshot and is unsuitable as the failure path. Do not call normal stepdown, cluster removal, or clean-shutdown routines that assume healthy state.

## 4. Operator procedures

These procedures describe the proposed user experience. Until implemented, use the [current cluster recovery guide](https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum) and preserve the original data before attempting recovery.

### A. The cluster still has quorum

Check readiness on surviving members and confirm the leader is making progress past the suspect entry. If one disk failed, the operator should not have to edit any Raft file.

1. Stop the affected node and prevent its supervisor from restarting it during repair.
2. For a transient problem with trustworthy local storage, follow procedure B. If the local state is suspect, remove the failed member through the healthy cluster, after checking whether it was already reaped.
3. Preserve its old data directory, repair or replace the storage, and join a fresh node using the normal membership procedure. For larger clusters consider catching it up as a non-voter before promotion.
4. Confirm the replacement catches up, becomes ready, and has the intended voting role. Check backups and CDC. Keep the old directory isolated until validation is complete.

A replacement needs a healthy source from which to reconstruct state. If replay on the replacement hits the same command, stop repeating the replacement procedure. Inspect the failing entry and whether a verified healthy snapshot beyond it is available.

### B. Repair the cause or install a fix, then retry unchanged history

Examples include freeing space on a healthy volume or upgrading the affected nodes to a build that recognizes AUTOINCREMENT exhaustion. Coordinate upgrades when replay semantics change. Preserve the original logs and snapshots. Suspected media damage warrants replacement or recovery from a verified copy.

For a stopped node, the proposed one-shot instruction is an empty file followed by a normal restart.

```sh
# Proposed interface only
touch /var/lib/rqlite/raft/quarantine.retry
```

On startup, require an existing incident, atomically consume the instruction into a durable retry-in-progress state, and retain the original marker. Ignore the clean-snapshot fast path. Reconstruct from a verified snapshot and intact Raft history. Use normal Raft commitment rules for the suffix. A cluster that lost quorum may need several repaired members to retry together. Keep application traffic gated until the previously failing position has been crossed successfully, or a verified replacement snapshot covers it.

Archive the record as resolved only after success. A repeated failure or crash during retry leaves the node quarantined and requires a new operator decision. Never use a permanent startup flag that retries forever. Deleting the marker forfeits diagnostics and bypasses the recovery checks.

### C. Every available recovery source stops at the same entry

First rule out shared storage limits or configuration mistakes. Compare the records, snapshot history, versions, index, term, and command fingerprint. If a corrected build or repaired environment can apply the original history, prefer B. If a verified recent backup meets the operator's recovery objectives, restoring it into a fresh cluster is also an option. State exactly which later writes would be lost.

If unchanged replay cannot restore service, **stop and isolate every member of the old cluster**. Disable automatic restarts and discovery that could reconnect them. Preserve the complete data directories, including any externally configured database paths, logs, snapshots and CDC state. Work offline with the best verified source. Select it by comparing histories and known commit evidence across surviving nodes, rather than taking the longest log on faith.

Reconstruct one new single-node cluster, validate it, and join fresh nodes. Never restart a node carrying old history against the recovered cluster. This follows the most robust procedure in the current guide and avoids coordinating divergent repairs across machines.

## 5. Offline recovery without editing Raft history

### Reuse the existing recovery machinery

The existing [peers.json procedure](https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum) lets an operator supply a new membership configuration. [RecoverNode](../store/state.go#L211) restores the latest snapshot into a temporary database, replays subsequent commands through the log's last index, writes a full recovery snapshot with the supplied configuration, and compacts the log. On success [Store.Open](../store/store.go#L705) renames `peers.json` to `peers.info`.

Two properties matter here. The existing procedure encounters the same fatal command during replay, and it can implicitly commit outstanding entries. It is appropriate for its documented lost-quorum scenario. Simply supplying a new membership list cannot repair a command that fails during replay.

Extract the restore, replay, and snapshot-building steps so a new offline operation can run them on a copy with an explicit replay policy. Keep the existing `peers.json` format and behavior for ordinary lost-quorum recovery. Only the offline tool may interpret a proposed `raft/recovery.json` plan for changing history. Normal startup must never execute such a plan automatically.

| Repair idea | Consequence |
| --- | --- |
| Delete the offending entry in place | Leaves an index gap. Replay expects to retrieve each entry in order. |
| Back up and rewrite the log, renumbering the tail | Changes the meaning of indexes held by snapshots, membership history, clients, CDC, and other members. |
| Replace a committed entry with a no-op in place | Two nodes could now have different contents for the same index and term. A backup makes the edit reversible locally but does not solve that conflict. |
| Reconstruct a new cluster from selected history | The original evidence stays intact. The operator can inspect the resulting database before starting the new cluster. Recommended for last-resort repair. |

### Select a recovery boundary

Suppose snapshot 95 is valid, the last successful application was 102, entry 103 failed, the last observed commit index was 106, and the local log ends at 108.

```text
Entry               101  102  103  104  105  106  107  108
Observed state       OK   OK  FAIL  ·    ·    ·    ?    ?
Recover before 103   ✓    ✓    –    –    –    –    –    –
Skip 103 through 106 ✓    ✓    –    ✓    ✓    ✓    –    –
```

Here the dots are known committed entries pending local execution. Question marks mean the operator lacks sufficient evidence. The observed commit index is a lower bound on what may have committed across the cluster. Compare all surviving records before deciding where to stop. A normal Raft apply proves the failing entry itself committed. Offline forced replay does not carry that guarantee.

**Recover before the failure.** Reconstruct the prefix through 102. This is the simplest state to reason about. It loses the entire suffix, including known committed writes at 104–106 and any later entries that actually committed. The word `truncate` describes what the new database includes. Source logs stay untouched.

```json
{
  "mode": "truncate",
  "before": 103,
  "term": 12,
  "entry_fingerprint": "sha256:…"
}
```

**Skip one verified entry.** Omit 103 only during reconstruction and replay through 106. This could be suitable for a standalone FTS5 diagnostic after the operator verifies its contents. The mismatch still needs investigation. Subsequent writes can fail or produce different results because they depended on the omitted entry.

```json
{
  "mode": "skip",
  "index": 103,
  "term": 12,
  "entry_fingerprint": "sha256:…",
  "replay_through": 106
}
```

**Default to a report, with no destructive action.** Require explicit acknowledgment of the exact omissions and boundary. Never silently include entries of uncertain commitment. Excluding them may also lose writes. If available evidence cannot establish a safe boundary, explain the uncertainty and require a separate disaster-recovery decision.

### Recovery planner and validation

Keep the tools in `rqlited`. These example flags are illustrative. The first command would inspect a stopped data directory. The second would build a candidate in a separate directory for review.

```sh
rqlited -recovery-plan /var/lib/rqlite
rqlited -recovery-plan -recovery-skip=103 -recovery-through=106 /var/lib/rqlite
```

The planner should tell the operator what will be kept, what may be lost, and which decisions remain. This example shows why the local log tail matters.

```text
Node node1       Snapshot 95       Last successful application 102
Failed entry 103, term 12          Execute, 1 statement, no transaction
Known committed through 106        Local log ends at 108

Retry unchanged history after fixing the cause.
Recover before 103 would omit 103–108, including committed entries.
Skip 103 through 106 would omit 103 and exclude 107–108 of unknown status.
Original data directory unchanged.
```

The planner and the final build should share these checks.

1. Require exclusive offline access. Verify source identity, the selected snapshot chain, a continuous log through the selected boundary, the exact failing entry, and adequate space for another database and snapshot. Refuse stale plans and conflicting recovery instructions. Use a scratch copy for any operation that could write, reap, upgrade, or compact the input.
2. Permit an omission only for one verified SQL command. Exclude membership changes, loads, chunked loads, arbitrary ranges, and commands already incorporated into the selected snapshot. Reject boundaries inside unfinished multi-entry operations. Never silently skip a second failure.
3. Show the number of statements, transaction mode and failed position if known. One entry can contain multiple clients' queued writes. A nontransactional batch may already have committed earlier statements locally. Reconstruct from before the entry to avoid carrying partial effects forward. Initially refuse ambiguous batches for skip mode. Never automatically remove just one statement.
4. Replay with the required extensions, foreign-key settings, original statement timestamps and random seeds. Record ordinary statement errors as well as fatal errors. Stop on a new fatal error. Warn about unpinned nondeterminism and extensions with external side effects. Isolate the process from production services and suppress CDC delivery.
5. Checkpoint the candidate and run database integrity checks. Include any relevant FTS5 external-content comparisons separately. A passing SQLite integrity check cannot tell whether the recovered balances, orders, or application invariants are correct. Let the operator inspect the candidate and review subsequent SQL errors.
6. Write a fresh full snapshot and single-voter configuration into a separate output directory, for example `/var/lib/rqlite.recovered`. Record the source snapshot, replay boundary, omissions, uncertainty, versions and validation results. Sync and publish only a complete candidate. Refuse to overwrite either the source or an existing output. A crash must leave the original usable and incomplete output clearly marked.
7. Start the approved candidate in isolation. Verify reads, controlled writes, restart and snapshot restore. Reconcile potentially acknowledged or queued writes and external effects. CDC consumers may already have seen events absent from the recovered database. Review delivery watermarks and downstream deduplication before re-enabling CDC. Re-enable backups carefully to preserve pre-incident restore points.
8. Join fresh members, verify their state, and restore client traffic only when the new cluster is ready. Keep old members fenced and retain the source data and recovery report. Once new writes are accepted, switching back to the old directory would itself lose changes.

## 6. Longer-term design alternatives

Quarantine improves diagnosis and recovery. It cannot decide whether an arbitrary SQL failure was deterministic. The following options address different parts of that problem.

### A. Execute speculatively on the leader

Run the request in isolation before proposing it. The leader can reject some predictable failures before committing the SQL. It must serialize speculative execution against exactly the database state that precedes the proposed entry. A leader change, outstanding proposal, or failed quorum must never publish speculative changes.

A simple implementation executes SQL twice on the leader. Retaining staged state until commit could avoid the second execution but requires coordinating publication with FSM application. Commit-time errors, explicit transactions, partial batch success, queued writes, CDC and extension side effects all need defined behavior. A leader's successful trial cannot guarantee successful execution elsewhere. Prototype only if retaining compact SQL entries justifies the coordination cost.

### B. Replicate the leader's changed pages

Execute SQL once on the leader. Capture modified pages privately, replicate the transaction through Raft, and publish only after commitment. Followers apply the resulting changes. [Dqlite's replication design](https://canonical.com/dqlite/docs/explanation/replication) demonstrates this approach using a custom SQLite VFS. Genuine local failures applying pages still require isolation.

This removes independent follower evaluation of time, randomness, triggers, query plans and SQL errors. It also requires a common database image, correct handling of truncation and checkpoints, and careful coordination of readers, leadership changes, snapshots, CDC and large transactions. A short UPDATE that touches millions of rows can turn a few bytes of SQL into a very large replicated write.

The existing [WAL tools](../db/wal/), [incremental snapshot implementation](../snapshot/DESIGN.md), single writer and driver VFS experience provide useful foundations. Capturing a transaction before publication is an additional problem. If investigated, compare Raft bytes, network traffic, memory, CPU, commit latency, throughput, catch-up and recovery time across small writes, queued batches, bulk updates, FTS5, and geographic links. Include failures before and after consensus. Keep this a research project until measured benefits warrant migration.

### C. Compare outcomes across replicas

Record outcomes keyed by Raft index, term and command fingerprint. A disagreement can help identify a suspect replica. Matching errors cannot establish equal database state or rule out a common resource limit. Equal successes can also conceal different data.

Keep comparison asynchronous and diagnostic initially. Blocking FSM application while awaiting another replicated decision can deadlock progress. A protocol authorizing continued execution would need durable, replayable decisions, safe treatment of partial effects, and a defined policy for partitions, offline members and single-node deployments.

### D. Quarantine and recover

This is the recommended operational investment. It protects the current consistency policy, makes failure visible and avoids repeated restarts after a durable marker is written. It works alongside any replication model. It still requires a recovery procedure when every voter encounters the same command.

### E. Refine SQLite failure classification

Audit the sites that produce each fatal primary code. Exempt a failure only when the engine can identify a deterministic cause and a later cleanup error cannot be hidden by the exemption. Document unsupported operations and narrowly restrict unsafe diagnostics when justified.

| Codes to investigate | Question |
| --- | --- |
| FULL, CORRUPT | Can the engine distinguish a logical limit or diagnostic mismatch from storage failure or structural damage? |
| NOMEM | Was a configured SQLite limit reached, or did an allocation fail locally? |
| READONLY, PERM, CANTOPEN | Did a common policy reject the operation, or did local access or filesystem state differ? |
| BUSY, LOCKED | Can local contention or connection state affect the result? |
| IOERR, NOTADB, NOLFS, PROTOCOL, INTERNAL, MISUSE | What evidence would justify treating a particular subtype as safe to continue? Retain conservative defaults without that evidence. |

Follow the precedent of [time pinning](../SPECS/PIN_TIME.md) and [random seeding](../SPECS/PIN_RANDOM.md) by addressing well-understood causes inside SQLite where practical. Add controls for real storage failures and test each exception through the DB layer, command processor and replay. Review the fork's patches at every SQLite upgrade.

### F. Replicate logical changesets

The driver's session support makes this worth considering for restricted workloads. The [SQLite session extension](https://www.sqlite.org/sessionintro.html) requires declared primary keys, ignores rows with NULL key components, and does not directly capture virtual tables. Schema changes need separate treatment. These limitations make changesets a poor general replacement for rqlite's existing SQL support.

## 7. Proposed delivery sequence

| Phase | Deliverable | Acceptance criteria |
| --- | --- | --- |
| 1. Persistent quarantine | Fence, persist and exit. Start in diagnostics on the next launch. Expose status, probes, metrics, a one-shot retry and an updated `raft/README`. | A supervised node enters diagnostics after one failure. Repeated restarts leave its database and Raft state untouched. Repair and retry can restore the original history. |
| 2. Offline recovery | Read-only assessment first, then prefix reconstruction, then verified single-entry omission. Produce a reviewable single-node candidate and report. | A cluster stopped by a repeatable failure can be reconstructed without changing any source. The recovered node can restart, snapshot and admit fresh replicas. |
| 3. Operational refinements | Direct live transition, guided replacement, CLI inspection and comparison of incident records. | No successful response, application, snapshot or CDC publication slips past the failure boundary. Operators can distinguish local failure from a shared replay problem. |
| Independent work | Audit error codes, evaluate the [external-content FTS policy](#option-to-disable-external-content-fts-by-default) and offline diagnostics, and benchmark replication alternatives if warranted. | Every exemption has a positive case and a storage or corruption control. Old entries replay identically across upgrades. Architecture decisions are backed by workload measurements. |

### Tests and documentation required before release

- **Persistence and restart.** Inject failures before and after each write, sync, rename and retry transition. Test disk full, denied writes, a read-only volume, truncated JSON, interrupted operations, duplicate restarts, and conflicting recovery files. Verify there is no automatic retry loop with an intact marker.
- **Isolation.** Fail a leader, follower, non-voter and single node. Check that healthy voters continue when possible. Verify no votes, queue acceptance, proxying, reads, backup, automatic restore, snapshot-on-close, compaction or CDC leakage. Exercise concurrent requests, shutdown, snapshot persistence, leadership changes and authenticated diagnostics.
- **Recovery.** Reproduce a shared deterministic failure with entries beyond it. Test unknown commitment, stale fingerprints, missing logs, prior snapshots, a second fatal error, partial batches, transaction rollback, ordinary errors in the suffix, and interrupted output creation. Compare source files before and after. Verify the recovered cluster through restart and new membership.
- **Operator guidance.** Publish a short decision tree beside the existing failure guide. Explain application responsibility for FTS5 maintenance, how to inspect a copy, how to distinguish liveness from readiness, when to replace a node, and when recovery could lose committed writes or expose previously uncommitted changes. Document the risks of granting arbitrary write access. Include worked single-node and three-node examples.

The first question for an operator should be **“Can a healthy quorum still make progress?”** If yes, restore a replica. If no, try to restore the original history. Only when that fails should an operator have to decide which data to sacrifice.

## Supplement on blocking FTS5 integrity checks on replicated writers

**Proposal.** Reject the [FTS5 `integrity-check` command](https://www.sqlite.org/fts5.html#the_integrity_check_command) on replicated write connections. Return an ordinary `SQLITE_ERROR` with the message `FTS5 integrity-check is disabled in rqlite`. Leave external-content tables, normal indexing, search, `rebuild` and `optimize` available. Operators can run the check on a downloaded backup using standard SQLite.

### Why reject the check before it runs?

In the [missing backfill example](#fts5-can-detect-a-mismatch-without-knowing-its-cause), replicas with identical content and index state should all report the same mismatch. But the check can also discover damage confined to one replica. Even though the comparison itself reads data, its result can determine whether other writes commit. If a transaction inserts a row and then runs the check, an ordinary error on just one replica would cause [rqlite to roll back](../db/conn.go) that replica's insert while the others commit it.

Rejecting the command before comparison gives every replica the same statement error regardless of index contents. Keep [fatal error classification](../db/db_errors.go) unchanged for actual corruption, including `SQLITE_CORRUPT_VTAB` (267), and for storage and resource failures.

### Scope and implementation

Blocking only the external-content comparison with rank 1 would cover the example. Blocking every explicit FTS5 integrity check also covers internal checks, at the cost of moving those diagnostics offline.

Add a connection setting to `rqlite/go-sqlite3`, disabled by default. In [`fts5SpecialInsert()`](https://github.com/rqlite/go-sqlite3/blob/v1.67.0/sqlite3-binding.c#L269037), check the setting in the decoded `integrity-check` branch before calling `sqlite3Fts5StorageIntegrity()`. This covers bound parameters and triggers without parsing SQL in Go. Leave SQLite's separate `PRAGMA integrity_check` path unchanged.

### Rollout and verification

Follow the [versioned replay policy](#rollout-and-replay). A historical check that succeeded inside a transaction must still succeed on replay of the same state. Record the policy on new Raft requests only after all replicas support it, and apply it consistently during live operation, restart and recovery.

Test omitted rank, rank 0 and rank 1 on healthy and mismatched indexes. Verify identical transaction rollback across replicas, continued service after rejection, and successful replay of pre-policy transactions. The [existing fatal-apply tests](../store/command_processor_test.go) use an explicit FTS5 check to detect damage. Retain independent coverage of genuine corruption so the guard cannot mask a regression.
