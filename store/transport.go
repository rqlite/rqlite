package store

import (
	"io"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/internal/rarchive/zstd"
	"github.com/rqlite/rqlite/v10/internal/rsync"
)

// Layer is the interface expected by the Store for network communication
// between nodes, which is used for Raft distributed consensus.
type Layer interface {
	net.Listener
	Dial(address string, timeout time.Duration) (net.Conn, error)
}

// Transport is the network service provided to Raft, and wraps a Listener.
type Transport struct {
	ly Layer
}

// NewTransport returns an initialized Transport.
func NewTransport(ly Layer) *Transport {
	return &Transport{
		ly: ly,
	}
}

// Dial creates a new network connection.
func (t *Transport) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return t.ly.Dial(string(addr), timeout)
}

// Accept waits for the next connection.
func (t *Transport) Accept() (net.Conn, error) {
	return t.ly.Accept()
}

// Close closes the transport
func (t *Transport) Close() error {
	return t.ly.Close()
}

// Addr returns the binding address of the transport.
func (t *Transport) Addr() net.Addr {
	return t.ly.Addr()
}

// NodeTransport is a wrapper around the Raft NetworkTransport, which allows
// custom configuration of the InstallSnapshot method.
type NodeTransport struct {
	*raft.NetworkTransport
	compressSnap bool

	heartbeatMu sync.RWMutex

	aeMu                   sync.RWMutex
	appendEntriesTxHandler func(req *raft.AppendEntriesRequest) error
	appendEntriesRxHandler func(req *raft.AppendEntriesRequest) error

	lastAppendEntriesRxTime rsync.AtomicTime
	commandCommitIndex      atomic.Uint64
	leaderCommitIndex       atomic.Uint64

	dstCh chan raft.RPC
	srcCh <-chan raft.RPC
	done  chan struct{}

	closeOnce sync.Once
	logger    *log.Logger
}

// NewNodeTransport returns an initialized NodeTransport.
func NewNodeTransport(transport *raft.NetworkTransport, compressSnap bool) *NodeTransport {
	n := &NodeTransport{
		NetworkTransport: transport,
		compressSnap:     compressSnap,
		dstCh:            make(chan raft.RPC),
		srcCh:            transport.Consumer(),
		done:             make(chan struct{}),
		logger:           log.New(os.Stderr, "[transport] ", log.LstdFlags),
	}

	n.consume(n.dstCh, n.srcCh, n.done)
	return n
}

// LastAppendEntriesRxTime returns the last time we received an AppendEntriesRPC.
func (n *NodeTransport) LastAppendEntriesRxTime() time.Time {
	return n.lastAppendEntriesRxTime.Load()
}

// CommandCommitIndex returns the index of the latest committed log entry
// which is applied to the FSM.
func (n *NodeTransport) CommandCommitIndex() uint64 {
	return n.commandCommitIndex.Load()
}

// LeaderCommitIndex returns the index of the latest committed log entry
// which is known to be replicated to the majority of the cluster. This value
// is monotonically increasing. It will never return a value lower than a value
// it returned previously.
func (n *NodeTransport) LeaderCommitIndex() uint64 {
	return n.leaderCommitIndex.Load()
}

// SetAppendEntriesTxHandler sets a callback that is called anytime the NodeTransport
// is used to send an AppendEntries request. The handler is called *before* the request
// is handed off to the Raft library.
func (n *NodeTransport) SetAppendEntriesTxHandler(cb func(req *raft.AppendEntriesRequest) error) {
	n.aeMu.Lock()
	defer n.aeMu.Unlock()
	n.appendEntriesTxHandler = cb
}

// SetAppendEntriesRxHandler sets a callback that is called anytime the NodeTransport
// receives an AppendEntries request. The handler is called *before* the request
// is handed off to the Raft library.
func (n *NodeTransport) SetAppendEntriesRxHandler(cb func(req *raft.AppendEntriesRequest) error) {
	n.aeMu.Lock()
	defer n.aeMu.Unlock()
	n.appendEntriesRxHandler = cb
}

// SetHeartbeatHandler wraps Raft's fast-path handler. It runs on connection
// goroutines that Raft's shutdown future doesn't wait for, and can persist
// a new term in the stable store.
func (n *NodeTransport) SetHeartbeatHandler(cb func(raft.RPC)) {
	if cb == nil {
		n.NetworkTransport.SetHeartbeatHandler(nil)
		return
	}
	n.NetworkTransport.SetHeartbeatHandler(func(rpc raft.RPC) {
		n.heartbeatMu.RLock()
		defer n.heartbeatMu.RUnlock()
		select {
		case <-n.done:
			return
		default:
			cb(rpc)
		}
	})
}

// Close stops the transport and waits for in-flight heartbeats before the
// Store closes the Raft stable store.
func (n *NodeTransport) Close() error {
	var err error
	n.closeOnce.Do(func() {
		close(n.done)
		n.heartbeatMu.Lock()
		defer n.heartbeatMu.Unlock()
		if n.NetworkTransport == nil {
			return
		}
		n.NetworkTransport.CloseStreams()
		err = n.NetworkTransport.Close()
	})
	return err
}

// InstallSnapshot is used to push a snapshot down to a follower. The data is read from
// the ReadCloser and streamed to the client.
func (n *NodeTransport) InstallSnapshot(id raft.ServerID, target raft.ServerAddress, args *raft.InstallSnapshotRequest,
	resp *raft.InstallSnapshotResponse, data io.Reader) error {
	r := data
	if n.compressSnap {
		zstdData, err := zstd.NewCompressor(data, args.Size, zstd.DefaultBufferSize)
		if err != nil {
			return err
		}
		r = zstdData
		defer zstdData.Close()
	}
	return n.NetworkTransport.InstallSnapshot(id, target, args, resp, r)
}

// AppendEntries sends the appropriate RPC to the target node.
func (n *NodeTransport) AppendEntries(id raft.ServerID, target raft.ServerAddress, args *raft.AppendEntriesRequest, resp *raft.AppendEntriesResponse) error {
	n.aeMu.RLock()
	defer n.aeMu.RUnlock()
	if n.appendEntriesTxHandler != nil {
		if err := n.appendEntriesTxHandler(args); err != nil {
			return err
		}
	}
	return n.NetworkTransport.AppendEntries(id, target, args, resp)
}

// Consumer returns a channel of RPC requests to be consumed.
func (n *NodeTransport) Consumer() <-chan raft.RPC {
	return n.dstCh
}

// Stats returns the current stats of the transport.
func (n *NodeTransport) Stats() map[string]any {
	return map[string]any{
		"last_append_entries_rx_time": n.LastAppendEntriesRxTime(),
		"command_commit_index":        n.CommandCommitIndex(),
		"leader_commit_index":         n.LeaderCommitIndex(),
		"compress_snap":               n.compressSnap,
	}
}

func (n *NodeTransport) consume(dstCh chan raft.RPC, srcCh <-chan raft.RPC, done chan struct{}) {
	go func() {
		for {
			select {
			case <-n.done:
				return
			case rpc := <-srcCh:
				switch cmd := rpc.Command.(type) {
				case *raft.InstallSnapshotRequest:
					if rpc.Reader != nil && n.compressSnap {
						rpc.Reader = zstd.NewDecompressor(rpc.Reader)
					}
				case *raft.AppendEntriesRequest:
					n.lastAppendEntriesRxTime.Store(time.Now())

					n.aeMu.RLock()
					handler := n.appendEntriesRxHandler
					n.aeMu.RUnlock()
					if handler != nil {
						if err := handler(cmd); err != nil {
							n.logger.Printf("AppendEntriesRxHandler error: %v", err)
						}
					}
					for _, e := range cmd.Entries {
						if e.Type == raft.LogCommand {
							n.commandCommitIndex.Store(e.Index)
						}
					}
					if cmd.LeaderCommitIndex > n.leaderCommitIndex.Load() {
						// There is a small window where a newly elected Leader's internal state can make the commit
						// index it sends be less than a commit index this node received from the previous leader.
						// It's not a safety issue as logs are always correct underneath. The Raft library has
						// the same checks internally.
						n.leaderCommitIndex.Store(cmd.LeaderCommitIndex)
					}
				case *raft.TimeoutNowRequest:
					n.logger.Printf("TimeoutNowRequest received on this node (%s) from node %s at %s",
						n.LocalAddr(), cmd.ID, cmd.Addr)
				}
				select {
				case dstCh <- rpc:
				case <-done:
					return
				}
			}
		}
	}()
}
