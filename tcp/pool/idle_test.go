package pool

import (
	"crypto/tls"
	"crypto/x509/pkix"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rtls"
)

// Test_NewChannelPool_RejectsNegativeMaxIdleTime verifies that constructing a
// pool with a negative idle timeout fails with an error.
func Test_NewChannelPool_RejectsNegativeMaxIdleTime(t *testing.T) {
	if _, err := NewChannelPool(4, factory, WithMaxIdleTime(-time.Second)); err == nil {
		t.Fatal("expected error for negative maxIdleTime, got nil")
	}
}

// Test_Get_DefaultPoolDoesNotExpireIdleConn verifies that a pool created
// without WithMaxIdleTime keeps idle connections open without expiring them.
func Test_Get_DefaultPoolDoesNotExpireIdleConn(t *testing.T) {
	srv := newTCPWatchedServer(t)
	p, err := NewChannelPool(4, srv.factory())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	conn, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}
	serverSide := srv.next(t)
	conn.Close()

	time.Sleep(50 * time.Millisecond)

	conn, err = p.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mustExchange(t, conn, serverSide) // Same underlying connection, not redialed.

	stats, _ := p.Stats()
	if exp, got := int64(0), stats["idle_expired"]; exp != got {
		t.Fatalf("expected %d idle_expired, got %v", exp, got)
	}
}

// Test_Get_ProactivelyClosesIdleConnAfterMaxIdleTime verifies that an idle
// connection exceeding maxIdleTime is closed proactively by the client without
// waiting for Get, freeing the peer side and dialing a fresh connection on the
// next Get.
func Test_Get_ProactivelyClosesIdleConnAfterMaxIdleTime(t *testing.T) {
	srv := newTCPWatchedServer(t)
	p, err := NewChannelPool(4, srv.factory(), WithMaxIdleTime(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	conn, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}
	serverSide := srv.next(t)
	conn.Close() // Return to pool; idle timer starts now.

	// The client must close the socket once maxIdleTime elapses, so the server
	// observes EOF without Get ever being called.
	serverSide.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	if _, err := serverSide.Read(b[:]); err != io.EOF {
		t.Fatalf("expected server to observe io.EOF after client idle expiry, got %v", err)
	}

	// Pool accounting reflects that the idle connection is already closed.
	if got := p.Len(); got != 0 {
		t.Fatalf("expected 0 live idle conns after expiry, got %d", got)
	}
	stats, _ := p.Stats()
	if exp, got := int64(1), stats["idle_expired"]; exp != got {
		t.Fatalf("expected %d idle_expired, got %v", exp, got)
	}
	if exp, got := int64(0), stats["stale_discarded"]; exp != got {
		t.Fatalf("expected %d stale_discarded, got %v", exp, got)
	}
	if exp, got := int64(0), stats["open_connections"]; exp != got {
		t.Fatalf("expected %d open_connections before next Get, got %v", exp, got)
	}

	// The next Get skips the expired entry and dials a fresh connection.
	conn, err = p.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mustExchange(t, conn, srv.next(t))

	stats, _ = p.Stats()
	if exp, got := int64(1), stats["open_connections"]; exp != got {
		t.Fatalf("expected %d open_connections after fresh dial, got %v", exp, got)
	}
}

// Test_Get_ReusesConnBeforeMaxIdleTime verifies that an idle connection
// borrowed before maxIdleTime elapses is reused and has its read deadline
// cleared so subsequent reads do not time out at the old idle deadline.
func Test_Get_ReusesConnBeforeMaxIdleTime(t *testing.T) {
	srv := newTCPWatchedServer(t)
	maxIdle := 200 * time.Millisecond
	p, err := NewChannelPool(4, srv.factory(), WithMaxIdleTime(maxIdle))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	conn, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}
	serverSide := srv.next(t)
	conn.Close()

	// Borrow immediately, well before maxIdle elapses.
	conn, err = p.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mustExchange(t, conn, serverSide) // Same underlying connection, not a new dial.

	// Wait past maxIdle and confirm the borrowed connection has no leftover
	// idle read deadline.
	time.Sleep(maxIdle + 50*time.Millisecond)
	if _, err := serverSide.Write([]byte{'y'}); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		t.Fatalf("client read on borrowed conn after maxIdle: %s", err)
	}
	stats, _ := p.Stats()
	if exp, got := int64(0), stats["idle_expired"]; exp != got {
		t.Fatalf("expected %d idle_expired, got %v", exp, got)
	}
}

// Test_Get_ProactivelyClosesIdleTLSConnAfterMaxIdleTime verifies that TLS
// connections in the pool are proactively closed once maxIdleTime elapses and
// replaced with a fresh TLS connection on the next Get.
func Test_Get_ProactivelyClosesIdleTLSConnAfterMaxIdleTime(t *testing.T) {
	certPEM, keyPEM, err := rtls.GenerateSelfSignedCertIPSAN(pkix.Name{CommonName: "localhost"},
		time.Hour, 2048, net.ParseIP("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	srv := newWatchedServer(t, ln)
	factory := func() (net.Conn, error) {
		return tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	}
	p, err := NewChannelPool(4, factory, WithMaxIdleTime(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	conn, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}
	serverSide := srv.next(t)
	mustExchange(t, conn, serverSide)
	conn.Close()

	// Wait for the client to close the idle TLS connection.
	serverSide.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	if _, err := serverSide.Read(b[:]); err != io.EOF {
		t.Fatalf("expected server to observe io.EOF after idle TLS expiry, got %v", err)
	}

	// Verify the pool dials a working replacement TLS connection.
	conn, err = p.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mustExchange(t, conn, srv.next(t))
	stats, _ := p.Stats()
	if exp, got := int64(1), stats["idle_expired"]; exp != got {
		t.Fatalf("expected %d idle_expired, got %v", exp, got)
	}
}

// Test_Get_ConcurrentWithIdleExpiry verifies that borrowing and returning
// connections right at the idle expiry boundary is race-free and always yields
// a usable connection.
func Test_Get_ConcurrentWithIdleExpiry(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var buf [1]byte
				for {
					if _, err := io.ReadFull(c, buf[:]); err != nil {
						return
					}
					if _, err := c.Write(buf[:]); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	p, err := NewChannelPool(8, func() (net.Conn, error) {
		return net.Dial("tcp", ln.Addr().String())
	}, WithMaxIdleTime(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var b [1]byte
			for i := range 25 {
				conn, err := p.Get()
				if err != nil {
					t.Errorf("Get failed: %s", err)
					return
				}
				if _, err := conn.Write([]byte{'p'}); err != nil {
					t.Errorf("Write on pooled conn failed: %s", err)
					conn.Close()
					return
				}
				if _, err := io.ReadFull(conn, b[:]); err != nil {
					t.Errorf("Read on pooled conn failed: %s", err)
					conn.Close()
					return
				}
				conn.Close()
				// Sleep around the 10ms expiry boundary to hit both reuse and expiry paths.
				time.Sleep(time.Duration(i%15) * time.Millisecond)
			}
		}()
	}
	wg.Wait()
}
