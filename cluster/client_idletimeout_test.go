package cluster

// Reproduction and fix tests for #3221:
// "Forwarded write fails with 'read protobuf length: EOF' when the pooled
// connection is about to reach the 30s idle timeout"

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// Test_Client_IdleTimeoutRace_Reproduce verifies that a request sent just
// before the service's idle timeout fires fails with "read protobuf length:
// EOF" when the pooled connection is handed out while the FIN is in transit.
func Test_Client_IdleTimeoutRace_Reproduce(t *testing.T) {
	const (
		connTimeout      = 300 * time.Millisecond
		lag              = 80 * time.Millisecond
		waitInRaceWindow = 240 * time.Millisecond
		requestTimeout   = 2 * time.Second
	)

	ml := mustNewMockTransport()
	s := New(ml, mustNewMockDatabase(), mustNewMockManager(), mustNewMockCredentialStore())
	s.connTimeout = connTimeout
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	proxy := mustNewLatencyProxy(t, s.Addr(), lag)
	c := NewClient(&simpleDialer{}, requestTimeout)

	// First request: warms the pool. Connection goes idle afterwards.
	if _, err := c.GetNodeMeta(context.Background(), proxy.Addr(), noRetries, requestTimeout); err != nil {
		t.Fatalf("first request failed unexpectedly: %v", err)
	}

	time.Sleep(waitInRaceWindow)

	_, err := c.GetNodeMeta(context.Background(), proxy.Addr(), noRetries, requestTimeout)
	if err == nil {
		t.Fatal("expected 'read protobuf length: EOF' but got no error — is the fix already applied?")
	}
	if !strings.Contains(err.Error(), "read protobuf length: EOF") {
		t.Fatalf("expected 'read protobuf length: EOF', got: %v", err)
	}
	t.Logf("reproduced: %v", err)
}

// Test_Client_IdleTimeoutRace_Fixed verifies that setting poolIdleTime below
// the service's connTimeout causes the pool to evict the idle connection and
// the subsequent request succeeds on a fresh connection.
func Test_Client_IdleTimeoutRace_Fixed(t *testing.T) {
	const (
		connTimeout      = 300 * time.Millisecond
		lag              = 80 * time.Millisecond
		waitInRaceWindow = 240 * time.Millisecond
		poolIdleTime     = 150 * time.Millisecond // < waitInRaceWindow, > lag
		requestTimeout   = 2 * time.Second
	)

	ml := mustNewMockTransport()
	s := New(ml, mustNewMockDatabase(), mustNewMockManager(), mustNewMockCredentialStore())
	s.connTimeout = connTimeout
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	proxy := mustNewLatencyProxy(t, s.Addr(), lag)
	c := NewClient(&simpleDialer{}, requestTimeout)
	c.setPoolMaxIdleTime(poolIdleTime)

	// First request: warms the pool.
	if _, err := c.GetNodeMeta(context.Background(), proxy.Addr(), noRetries, requestTimeout); err != nil {
		t.Fatalf("first request failed: %v", err)
	}

	// Wait inside the race window — same timing as the reproduce test.
	time.Sleep(waitInRaceWindow)

	// Pool evicts the idle connection (idle > poolIdleTime), dials fresh.
	if _, err := c.GetNodeMeta(context.Background(), proxy.Addr(), noRetries, requestTimeout); err != nil {
		t.Fatalf("second request failed after fix: %v", err)
	}
}

// mustNewLatencyProxy returns a TCP proxy that adds one-way delay lag to each
// direction, with an extra lag delay before forwarding the service's EOF.
func mustNewLatencyProxy(t *testing.T, target string, lag time.Duration) *latencyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &latencyProxy{ln: ln, target: target, lag: lag}
	go p.serve()
	t.Cleanup(func() { ln.Close() })
	return p
}

type latencyProxy struct {
	ln     net.Listener
	target string
	lag    time.Duration
}

func (p *latencyProxy) Addr() string { return p.ln.Addr().String() }

func (p *latencyProxy) serve() {
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.forward(clientConn)
	}
}

// forward copies bidirectionally with lag added to each direction.
// When the service closes, the client side is closed only after an extra lag,
// simulating the propagation delay of the TCP FIN.
func (p *latencyProxy) forward(clientConn net.Conn) {
	defer clientConn.Close()

	serviceConn, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer serviceConn.Close()

	// Client→Service: each chunk is delayed by lag before forwarding.
	go func() {
		p.copyWithLag(serviceConn, clientConn)
		serviceConn.Close()
	}()

	// Service→Client: each chunk delayed by lag.
	// On EOF from service, sleep an extra lag before closing clientConn,
	// simulating the FIN traveling across the network to the client.
	p.copyWithLag(clientConn, serviceConn)
	time.Sleep(p.lag)
}

// copyWithLag copies from src to dst, sleeping lag before each write.
func (p *latencyProxy) copyWithLag(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			time.Sleep(p.lag)
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				// swallow normal close errors
				_ = err
			}
			return
		}
	}
}
