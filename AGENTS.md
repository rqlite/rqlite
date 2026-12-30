# AGENTS.md

You are in the codebase for rqlite, the lightweight distributed fault-tolerant database built on SQLite, Raft consensus, and written in Go.

## Build and Test Commands

```bash
# Build all binaries
go install ./...

# Run all tests
go test ./...

# Run tests with race detection
go test -race ./...

# Run a single package's tests
go test ./store
go test ./db

# Run a specific test
go test -run TestStoreSingleNode ./store

# Lint (must pass before commits)
go vet ./...
gofmt -l .

# Format code (always run after modifying Go files)
go fmt ./...
```

## End-to-End Tests

E2E tests require building the binaries first:
```bash
go install ./...
RQLITED_PATH=$(go env GOPATH)/bin/rqlited python3 system_test/e2e/single_node.py
RQLITED_PATH=$(go env GOPATH)/bin/rqlited python3 system_test/e2e/multi_node.py
```

## Pull Requests

Immediately before creating a pull request, run `python3 tools/get_gh_latest.py` from the repository root. Use the predicted PR number in the `CHANGELOG.md` entry. After creating the PR, verify the assigned number and correct the entry if it differs.

## Architecture Overview

rqlite is a distributed relational database built on SQLite with Raft consensus. Key design principle: single binary with no external dependencies.

### Core Packages

- **store/** - Central component managing Raft consensus. Contains FSM (Finite State Machine) that applies commands to SQLite. Handles Execute (writes), Query (reads), snapshots, and cluster coordination.

- **db/** - SQLite abstraction layer. Manages WAL (Write-Ahead Logging), checkpoints, and database hooks for CDC. Uses a forked go-sqlite3 (`github.com/rqlite/go-sqlite3`).

- **http/** - REST API server. Endpoints: `/db/execute` (writes), `/db/query` (reads), `/db/request` (unified). Handles consistency levels, authentication, and node status.

- **cluster/** - Inter-node communication using protobuf over TCP. Handles request forwarding to leader, node joins/removes.

- **command/** - Protobuf definitions for all operations (execute, query, backup, etc.). Located in `command/proto/`.

- **snapshot/** - Raft snapshot management. Supports full and incremental snapshots for efficient log truncation.

- **cdc/** - Change Data Capture. Hooks into SQLite preupdate/update callbacks, delivers changes to webhooks.

### Data Flow

**Writes**: HTTP request → Store (Raft consensus) → FSM applies to SQLite → Response

**Reads**: HTTP request → Consistency check → Query SQLite → Response

Consistency levels: none, weak, linearizable, strong (leader-only reads)

### Entry Points

- `cmd/rqlited/` - Server binary
- `cmd/rqlite/` - CLI client
- `cmd/rqbench/` - Benchmarking tool

### Key Dependencies

- `github.com/hashicorp/raft` - Consensus algorithm
- `github.com/rqlite/go-sqlite3` - Forked SQLite driver with additional hooks
- `go.etcd.io/bbolt` - BoltDB for Raft log storage
- `google.golang.org/protobuf` - Protocol buffer messages

## API and Consistency Model

### HTTP Endpoints
- `/db/execute` - Write operations (INSERT, UPDATE, DELETE)
- `/db/query` - Read operations (SELECT)
- `/db/request` - Unified endpoint accepting both reads and writes

### Read Consistency Levels (via `level` query parameter)
- **weak** (default) - Fast, checks local leadership state, may have ~1s staleness
- **linearizable** - Verifies leadership via quorum heartbeat, ensures up-to-date reads
- **none** - Direct local reads, fastest but may be stale; use `freshness` param to bound staleness
- **strong** - Query goes through Raft log, slowest, mainly for testing

### Write Modes
- **Standard** - Waits for Raft consensus before returning
- **Queued** (`?queue`) - Returns immediately, batched automatically, orders of magnitude faster
- **Bulk** - Multiple statements in single request/Raft entry for better throughput

### Non-deterministic Function Handling
Writes are stored in the Raft log exactly as received. Each statement carries the time the receiving node got it, and each request carries a random seed. When a node applies the request it sets SQLite's clock to that time and seeds `RANDOM()` and `RANDOMBLOB()` on the write connection, so functions like `RANDOM()` and `datetime('now')` give identical results on all replicas, including in column defaults and triggers. Disable with `?norwrandom` or `?norwtime`. Only `/db/query` at strong consistency still rewrites these functions in the SQL. See `SPECS/PIN_TIME.md` and `SPECS/PIN_RANDOM.md`.

## Clustering

- Raft quorum requires `(N/2)+1` nodes (3-node cluster tolerates 1 failure, 5-node tolerates 2)
- Auto-discovery via DNS, DNS-SRV, Consul, or etcd
- Manual clustering via `-join` flag or `-bootstrap-expect N` for simultaneous startup
- **Read-only nodes** (`-raft-non-voter`): Receive replication but don't vote, scale read throughput

## Operational Features

- **Hot backup**: `/db/backup` endpoint, supports SQL dump (`?fmt=sql`) and compression (`?compress`)
- **Auto-backup**: Periodic backups to S3, GCS, MinIO, or local filesystem
- **Restore**: `/boot` (fast, single-node) or `/db/load` (works on clusters)
- **CDC**: Streams INSERT/UPDATE/DELETE to webhooks with at-least-once delivery
- **Extensions**: Load SQLite extensions via `-extensions-path`

## Performance Notes

- Disk I/O (Raft fsync) is the primary bottleneck
- Queued writes dramatically improve throughput with small durability tradeoff
- SQLite runs in WAL mode with `SYNCHRONOUS=off` (Raft provides durability)
- Snapshot tuning: `-raft-snap` (entries), `-raft-snap-wal-size` (WAL size threshold)

## Code Style Guidelines

- Always run `go fmt` on modified Go source files
- Start every Go test function name with `Test_`, as in `Test_SamplerCollection`
- In table-driven tests, suffix fields that specify an expected failure or error with `Exp`, as in `failExp bool` and `errExp error`
- In Go test files (`*_test.go`), place unexported helper functions at the end of the file, after all tests
- Name test helpers that must succeed using the `mustXXX` convention, as in `mustRegisterTestSource`
- Write function comments for callers. Describe what the function does and what it guarantees. Leave details of when a particular caller invokes it at the call site
- Give every test a short GoDoc comment explaining the behavior being verified. State the relevant conditions and the expected outcome. A reader should understand the purpose of the test without reading its implementation.
- Describe the behavior in plain English. Omit test setup, implementation mechanics, and incidental details unless they are essential to understanding the test.
- Prefer concise comments, typically two or three lines. Do not add words simply to meet a line count.

  ```go
  // Test_ServiceInsecureOverridesEnv verifies that -otlp-insecure takes
  // precedence over OpenTelemetry TLS environment variables.
  ```

- Use inline comments to explain the intent of the nearby code or a non-obvious constraint. In tests, make clear what an assertion verifies without assuming the reader knows the implementation
- Before finishing a change, reread each new or modified comment from the perspective of someone unfamiliar with the code. Check that it explains the intended behavior accurately and independently of the surrounding implementation.
- Prefer standard library packages over third-party dependencies
- If using a third-party package, explain why it's necessary
