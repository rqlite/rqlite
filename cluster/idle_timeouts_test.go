package cluster

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	command "github.com/rqlite/rqlite/v10/command/proto"
)

// Test_ClientIdleExpiryAvoidsServerTimeoutRace verifies that across a high-latency
// link, setting the client pool's idle timeout below the service's read timeout
// eliminates the race where a forwarded write collides with an in-flight server
// idle-timeout FIN and fails with EOF.
func Test_ClientIdleExpiryAvoidsServerTimeoutRace(t *testing.T) {
	ml := mustNewMockTransport()
	db := mustNewMockDatabase()
	db.executeFn = func(er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error) {
		return nil, 1, nil
	}
	s := New(ml, db, mustNewMockManager(), mustNewMockCredentialStore())
	// Mirror the 1:2 production ratio (30s client vs 60s server) at fast test scale.
	s.connTimeout = 400 * time.Millisecond
	released := make(chan struct{}, 16)
	s.connReleased = func() { released <- struct{}{} }
	if err := s.Open(); err != nil {
		t.Fatalf("failed to open cluster service: %s", err)
	}
	defer s.Close()

	// Add 80ms one-way latency (160ms RTT) so an unmitigated server close at
	// 400ms would create a 160ms failure window from ~240ms to 400ms idle.
	proxy := mustNewLatencyProxy(t, s.Addr(), 80*time.Millisecond)
	defer proxy.Close()

	c := NewClient(&simpleDialer{}, 5*time.Second)
	c.maxIdleTime = 200 * time.Millisecond

	// Wait spans covering reuse (<200ms), the client expiry boundary (~200ms),
	// the server's old race window (260ms..380ms), and past server timeout (450ms).
	waits := []time.Duration{
		50 * time.Millisecond,
		190 * time.Millisecond,
		210 * time.Millisecond,
		260 * time.Millisecond,
		320 * time.Millisecond,
		380 * time.Millisecond,
		450 * time.Millisecond,
	}

	// Prime the pool with one connection.
	if _, _, err := c.Execute(context.Background(), executeRequestFromString("INSERT INTO foo VALUES (0)"),
		proxy.Addr(), nil, 5*time.Second, noRetries); err != nil {
		t.Fatalf("initial execute failed: %s", err)
	}

	for _, wait := range waits {
		time.Sleep(wait)
		if _, _, err := c.Execute(context.Background(), executeRequestFromString("INSERT INTO foo VALUES (1)"),
			proxy.Addr(), nil, 5*time.Second, noRetries); err != nil {
			t.Fatalf("execute after %v idle failed: %s", wait, err)
		}
	}

	// Verify the client proactively closes an idle connection and releases the
	// server's handler slot well before the server's own connTimeout fires.
	for len(released) > 0 {
		<-released
	}
	start := time.Now()
	select {
	case <-released:
		// Client closes at ~200ms + 80ms FIN transit (~280ms), well before
		// the server's 400ms connTimeout.
		if elapsed := time.Since(start); elapsed >= s.connTimeout {
			t.Fatalf("expected client to release server conn before server timeout (%v), took %v",
				s.connTimeout, elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server connection was not released after client idle timeout")
	}
}

// latencyProxy forwards TCP streams and FINs with a fixed one-way delay in each
// direction, reproducing the in-flight FIN window seen on cross-region links.
type latencyProxy struct {
	ln     net.Listener
	target string
	delay  time.Duration

	mu    sync.Mutex
	conns []net.Conn
}

func mustNewLatencyProxy(t *testing.T, target string, delay time.Duration) *latencyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start latency proxy: %s", err)
	}
	p := &latencyProxy{
		ln:     ln,
		target: target,
		delay:  delay,
	}
	go p.serve()
	return p
}

func (p *latencyProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *latencyProxy) Close() error {
	err := p.ln.Close()
	p.mu.Lock()
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
	p.mu.Unlock()
	return err
}

func (p *latencyProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns = append(p.conns, c)
	p.mu.Unlock()
}

func (p *latencyProxy) serve() {
	for {
		down, err := p.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", p.target)
		if err != nil {
			down.Close()
			continue
		}
		p.track(down)
		p.track(up)
		go func() {
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				p.pipe(down, up)
			}()
			go func() {
				defer wg.Done()
				p.pipe(up, down)
			}()
			wg.Wait()
			down.Close()
			up.Close()
		}()
	}
}

// pipe copies bytes from src to dst in order, delaying every chunk and the
// final half-close (FIN) by p.delay.
func (p *latencyProxy) pipe(src, dst net.Conn) {
	type chunk struct {
		due  time.Time
		data []byte
	}
	ch := make(chan chunk, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for item := range ch {
			if d := time.Until(item.due); d > 0 {
				time.Sleep(d)
			}
			if len(item.data) == 0 {
				if tc, ok := dst.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				} else {
					_ = dst.Close()
				}
				return
			}
			if _, err := dst.Write(item.data); err != nil {
				return
			}
		}
	}()

	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			ch <- chunk{due: time.Now().Add(p.delay), data: cp}
		}
		if err != nil {
			if err == io.EOF {
				ch <- chunk{due: time.Now().Add(p.delay)}
			}
			close(ch)
			<-done
			return
		}
	}
}
