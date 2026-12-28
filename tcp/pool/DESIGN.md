# TCP Connection Pool Design

## Purpose

Package `pool` provides a bounded, thread-safe pool of `net.Conn` connections (`Pool` interface, implemented by `channelPool`) used to amortize TCP and TLS handshake costs across repeated requests to the same peer.

Borrowing a connection via `Get` returns a `*Conn` wrapper. Calling `Close` on that wrapper returns the underlying connection to the pool (unless the pool is full or closed). Calling `MarkUnusable` before `Close` discards and closes the connection instead — callers use this whenever an exchange fails or the remote peer asks to close the connection.

## Watching Idle Connections

A naive connection pool only learns that a remote peer died after handing the connection out and writing a request to it. For non-idempotent operations (such as forwarded database writes), a failure on the subsequent read is ambiguous: the caller cannot tell whether the peer closed the connection before reading the request or applied it and crashed before replying.

To avoid handing out dead connections, every connection sitting in the pool is wrapped in an `idleConn` with a dedicated watcher goroutine that blocks in `Read`:

- Nothing is expected to arrive on an idle connection, so any `EOF`, reset, error, or unexpected byte marks the connection dead and closes it immediately.
- Reading through the `net.Conn` interface (rather than peeking at the raw socket) allows `*tls.Conn` to consume idle post-handshake messages such as TLS 1.3 session tickets without falsely marking the connection dead.
- When `Get` borrows an idle connection, `activate` wakes the watcher by setting a read deadline in the past (`aLongTimeAgo`), waits for the watcher to exit, checks whether the connection is still usable, and clears the read deadline before returning it.

## Client-Owned Idle Expiration (`WithMaxIdleTime`)

A watcher can only observe a remote close after the peer's `FIN` reaches the local kernel. If the remote server is responsible for closing idle connections after timeout $T$, there is an unavoidable race window roughly one round-trip ($2L$) wide: a client can borrow a connection whose server `FIN` is still in flight, write a request that arrives after the server has already closed, and fail with `EOF`. No local socket check or watcher can close that window because the packet is physically in transit.

The standard industry pattern for persistent connection pools (load balancers, HTTP proxies, database drivers) is to invert ownership of normal idle closes:

- **The client pool owns idle cleanup**, using `WithMaxIdleTime` set well below the remote server's idle timeout (with a margin far larger than worst-case RTT and scheduling jitter). Because the client removes and closes the connection *before* the server's timer fires, no request can race an idle-timeout `FIN`.
- **The server's idle timeout remains as a defensive safety net** against misbehaving, hung, or blackholed clients — not as the primary idle reaper.

`WithMaxIdleTime` defaults to `0` (disabled). When a positive duration is configured:

1. `newIdleConn` computes `expiresAt = time.Now().Add(maxIdleTime)` and sets it as the connection's read deadline before starting the watcher.
2. When `expiresAt` elapses while the connection is idle, the watcher's `Read` returns `os.ErrDeadlineExceeded` with `activating == false`. The watcher proactively closes the socket right away — releasing both client resources and the remote server's handler goroutine without waiting for the next `Get` — and records the retirement in `idle_expired`.
3. `activate` checks `expired()` both before waking the watcher and again after the watcher exits, closing the boundary race where `expiresAt` elapses at the same instant `Get` tries to borrow the connection.

## Key Invariants and Trade-offs

- **No lock acquisition in the watcher.** `pool.Close` holds `channelPool.mu` while draining the channel and waiting for each watcher to exit (`<-ic.done`). `watch` therefore never touches `channelPool.mu` and only uses atomics and `sync.Once`.
- **Single-close and accurate accounting.** `idleConn` guards leaving the idle count (`leaveOnce`) and closing the underlying socket / decrementing `nOpenConns` (`closeOnce`) with `sync.Once`, so `Len()` and `Stats()` stay exact across concurrent expiry, `Get`, and `pool.Close`. Counters are updated before `ic.Conn.Close()` so stats are already consistent the moment a peer observes `EOF`.
- **Tombstones in the channel.** Proactively closed `idleConn` entries remain in the buffered channel until drained by `Get` (or `pool.Close`), which skips them without extra syscalls. `Len()` and `Stats()["idle"]` track live idle connections via `nIdle`, not raw channel length.
- **Scope of the guarantee.** Client-side idle expiration eliminates the planned idle-timeout race. An *unplanned* close (server crash, process kill, or network drop) while a `FIN`/`RST` is in flight remains inherently unobservable at the TCP layer; callers that cannot tolerate duplicate execution must surface such errors rather than retrying blindly.
