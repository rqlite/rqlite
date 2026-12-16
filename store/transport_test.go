package store

import (
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func Test_NewTransport(t *testing.T) {
	if NewTransport(nil) == nil {
		t.Fatal("failed to create new Transport")
	}
}

// Test_NodeTransport_CloseWaitsForHeartbeat holds a heartbeat in the network
// handler while the Store shuts down. The handler must still be able to save
// a term before the Store closes its Raft stable store.
func Test_NodeTransport_CloseWaitsForHeartbeat(t *testing.T) {
	s, ln := mustNewStore(t)
	defer ln.Close()
	s.NoSnapshotOnClose = true
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}

	// Pause the fast-path handler just before it writes to Bolt.
	entered := make(chan struct{})
	release := make(chan struct{})
	saved := make(chan error, 1)
	s.raftTn.SetHeartbeatHandler(func(rpc raft.RPC) {
		close(entered)
		<-release
		saved <- s.raftStable.SetUint64([]byte("test-term"), rpc.Command.(*raft.AppendEntriesRequest).Term)
		rpc.Respond(&raft.AppendEntriesResponse{}, nil)
	})

	// Send a heartbeat over loopback. Shutdown can close the connection before
	// the reply arrives, so only the handler's write matters.
	sent := make(chan error, 1)
	go func() {
		req := &raft.AppendEntriesRequest{Term: 3, RPCHeader: raft.RPCHeader{Addr: []byte(s.Addr())}}
		sent <- s.raftTn.AppendEntries("peer", s.raftTn.LocalAddr(), req, &raft.AppendEntriesResponse{})
	}()
	select {
	case <-entered:
	case err := <-sent:
		close(release)
		s.Close(true)
		t.Fatalf("heartbeat returned without entering handler: %v", err)
	}

	closed := make(chan error, 1)
	go func() { closed <- s.Close(true) }()
	<-s.raftTn.done
	select {
	case err := <-closed:
		close(release)
		t.Fatalf("Store closed with a heartbeat in flight (close error %v, term write error %v)", err, <-saved)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-saved; err != nil {
		t.Fatalf("saving term during shutdown: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	<-sent
}
