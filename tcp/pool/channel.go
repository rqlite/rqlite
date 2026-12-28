package pool

import (
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// aLongTimeAgo is a non-zero time far in the past. Setting it as a read
// deadline wakes a blocked Read with a timeout error at once.
var aLongTimeAgo = time.Unix(1, 0)

// channelPool implements the Pool interface based on buffered channels.
type channelPool struct {
	// storage for our net.Conn connections
	mu    sync.RWMutex
	conns chan *idleConn

	// net.Conn generator
	factory     Factory
	maxIdleTime time.Duration
	nOpenConns  atomic.Int64
	nIdle       atomic.Int64
	nStale      atomic.Int64
	nExpired    atomic.Int64

	// deadHook, if set, is called by a watcher that has found its idle
	// connection unusable. Tests use it to wait for that moment.
	deadHook func()
}

// Factory is a function to create new connections.
type Factory func() (net.Conn, error)

// Option configures a channelPool created by NewChannelPool.
type Option func(*channelPool)

// WithMaxIdleTime sets the maximum duration a connection may sit idle in the
// pool before the pool proactively closes it and refuses to hand it out again.
// A duration of zero disables idle expiration, which is the default. Negative
// durations are rejected by NewChannelPool.
func WithMaxIdleTime(d time.Duration) Option {
	return func(c *channelPool) {
		c.maxIdleTime = d
	}
}

// NewChannelPool returns a new pool based on buffered channels with a maximum
// capacity. By default idle connections do not expire; pass WithMaxIdleTime to
// proactively close connections that remain unused past a limit. During a Get(),
// if no usable connection is available in the pool, a new connection is created
// via factory.
func NewChannelPool(maxCap int, factory Factory, opts ...Option) (Pool, error) {
	if factory == nil {
		return nil, errors.New("factory is nil")
	}
	if maxCap <= 0 {
		return nil, errors.New("invalid capacity settings")
	}
	c := &channelPool{
		conns:   make(chan *idleConn, maxCap),
		factory: factory,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.maxIdleTime < 0 {
		return nil, errors.New("invalid max idle time")
	}
	return c, nil
}

// Get implements the Pool interface's Get() method. If there is no new
// connection available in the pool, a new connection will be created via the
// Factory() method. Do not call Get() on a closed pool.
//
// An idle connection whose remote side has gone away or that has exceeded
// maxIdleTime is closed and skipped, so a connection returned by Get is one
// the pool has no reason to doubt.
func (c *channelPool) Get() (net.Conn, error) {
	conns, factory := c.getConnsAndFactory()
	if conns == nil {
		return nil, ErrClosed
	}

	// Wrap our connections with our custom net.Conn implementation (wrapConn
	// method) that puts the connection back to the pool if it's closed.
	for {
		select {
		case ic := <-conns:
			if ic == nil {
				return nil, ErrClosed
			}
			conn, ok := ic.activate()
			if !ok {
				continue
			}
			return c.wrapConn(conn), nil
		default:
			conn, err := factory()
			if err != nil {
				return nil, err
			}
			c.nOpenConns.Add(1)
			return c.wrapConn(conn), nil
		}
	}
}

// Close closes every connection in the pool.
func (c *channelPool) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	conns := c.conns
	c.conns = nil
	c.factory = nil

	if conns == nil {
		return
	}

	close(conns)
	for ic := range conns {
		ic.Close()
	}
	c.nIdle.Store(0)
	c.nOpenConns.Store(0)
}

// Len returns the number of live idle connections.
func (c *channelPool) Len() int {
	return int(c.nIdle.Load())
}

// Stats returns stats for the pool.
func (c *channelPool) Stats() (map[string]any, error) {
	conns, _ := c.getConnsAndFactory()
	return map[string]any{
		"idle":                 int(c.nIdle.Load()),
		"open_connections":     c.nOpenConns.Load(),
		"max_open_connections": cap(conns),
		"stale_discarded":      c.nStale.Load(),
		"idle_expired":         c.nExpired.Load(),
	}, nil
}

// put puts the connection back to the pool. If the pool is full or closed,
// conn is simply closed. A nil conn will be rejected.
func (c *channelPool) put(conn net.Conn) error {
	if conn == nil {
		return errors.New("connection is nil. rejecting")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	// Only put adds to the channel, and put holds the lock, so a channel with
	// room now still has room below. A closed or full pool closes the
	// connection instead.
	if c.conns == nil || len(c.conns) == cap(c.conns) {
		return c.discard(conn)
	}
	c.nIdle.Add(1)
	c.conns <- newIdleConn(c, conn)
	return nil
}

// discard closes a connection the pool opened and will not hand out again.
func (c *channelPool) discard(conn net.Conn) error {
	c.nOpenConns.Add(-1)
	return conn.Close()
}

// connDead records that a watcher found an idle connection unusable.
func (c *channelPool) connDead() {
	c.nStale.Add(1)
	if c.deadHook != nil {
		c.deadHook()
	}
}

func (c *channelPool) getConnsAndFactory() (chan *idleConn, Factory) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conns, c.factory
}

// wrapConn wraps a standard net.Conn in a pool Conn.
func (c *channelPool) wrapConn(conn net.Conn) net.Conn {
	p := &Conn{c: c}
	p.Conn = conn
	return p
}

// idleConn is a connection sitting in the pool. While it is idle a watcher
// goroutine blocks reading from it. Nothing is expected to arrive on an idle
// connection, so that read only returns when the remote side has closed it,
// reset it, sent something unexpected, or the pool's idle timeout has elapsed
// -- in every case the connection is closed proactively and will not be handed
// out again. The watcher is stopped, and its verdict read, when the connection
// is activated for use.
//
// When maxIdleTime is set shorter than the remote server's idle timeout, the
// client retires and closes idle connections before the server does, avoiding
// the race where a request crosses paths with an in-flight server FIN. A
// connection that dies unexpectedly while a FIN is still in flight can still
// be handed out, since the watcher only learns of it when the network poller
// delivers the event.
type idleConn struct {
	net.Conn
	c *channelPool

	done       chan struct{} // closed when the watcher exits
	dead       atomic.Bool   // set when the connection must not be reused
	activating atomic.Bool   // set by activate before waking the watcher
	closing    atomic.Bool   // set by Close so pool shutdown is not counted as stale
	leaveOnce  sync.Once
	closeOnce  sync.Once
	expiresAt  time.Time // zero when idle expiration is disabled
}

// newIdleConn starts watching conn. Any read deadline left armed by the
// previous user is replaced with expiresAt (or cleared if maxIdleTime is zero).
func newIdleConn(c *channelPool, conn net.Conn) *idleConn {
	var expiresAt time.Time
	if c.maxIdleTime > 0 {
		expiresAt = time.Now().Add(c.maxIdleTime)
	}
	conn.SetReadDeadline(expiresAt)
	ic := &idleConn{
		Conn:      conn,
		c:         c,
		done:      make(chan struct{}),
		expiresAt: expiresAt,
	}
	go ic.watch()
	return ic
}

func (ic *idleConn) leaveIdle() {
	ic.leaveOnce.Do(func() { ic.c.nIdle.Add(-1) })
}

func (ic *idleConn) closeConn() error {
	var err error
	ic.closeOnce.Do(func() {
		ic.c.nOpenConns.Add(-1)
		err = ic.Conn.Close()
	})
	return err
}

func (ic *idleConn) expired() bool {
	return !ic.expiresAt.IsZero() && !time.Now().Before(ic.expiresAt)
}

// watch blocks reading from the connection until it is activated, reaches
// maxIdleTime, or proves unusable. Reading through the connection, rather than
// peeking at the socket beneath it, lets a TLS connection consume the
// post-handshake messages a server sends while idle, such as session tickets,
// which are not data and do not make the connection unusable.
func (ic *idleConn) watch() {
	defer close(ic.done)
	var b [1]byte
	_, err := ic.Conn.Read(b[:])
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if ic.activating.Load() {
			// activate woke us to reclaim the connection.
			return
		}
		// Idle timeout elapsed before activate started: update counters before
		// closing so the client owns the idle close and frees remote resources.
		ic.dead.Store(true)
		ic.c.nExpired.Add(1)
		ic.leaveIdle()
		ic.closeConn()
		return
	}
	if ic.closing.Load() {
		return
	}
	// Data, EOF, reset, or any other error: the connection is done for.
	ic.dead.Store(true)
	ic.leaveIdle()
	ic.closeConn()
	ic.c.connDead()
}

// activate stops the watcher and returns the connection for use, reporting
// whether it is still usable. When ok is false, the underlying connection has
// already been closed.
func (ic *idleConn) activate() (net.Conn, bool) {
	ic.leaveIdle()
	if ic.expired() {
		// Past maxIdleTime: wake the watcher without setting activating so it
		// takes the idle-expiry path if it has not already exited.
		ic.Conn.SetReadDeadline(aLongTimeAgo)
		<-ic.done
		ic.closeConn()
		return nil, false
	}
	ic.activating.Store(true)
	ic.Conn.SetReadDeadline(aLongTimeAgo)
	<-ic.done
	if ic.dead.Load() {
		ic.closeConn()
		return nil, false
	}
	// Guard the boundary where expiresAt elapsed just as activate woke watch.
	if ic.expired() {
		ic.c.nExpired.Add(1)
		ic.closeConn()
		return nil, false
	}
	ic.Conn.SetReadDeadline(time.Time{})
	return ic.Conn, true
}

// Close closes the connection and waits for its watcher to exit.
func (ic *idleConn) Close() error {
	ic.closing.Store(true)
	ic.leaveIdle()
	err := ic.closeConn()
	<-ic.done
	return err
}
