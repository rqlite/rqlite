// Package proxy provides leader-forwarding logic for rqlite operations.
// It tries a local store operation first and, if the store returns
// ErrNotLeader, transparently forwards the request to the current
// Raft leader via the cluster interface.
package proxy

import (
	"context"
	"errors"
	"sync"
	"time"

	clstrPB "github.com/rqlite/rqlite/v10/cluster/proto"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/metrics"
	"github.com/rqlite/rqlite/v10/store"
)

var (
	// ErrNotLeader is returned when noForward is true and the local
	// node is not the Raft leader. It is an alias for store.ErrNotLeader
	// so errors.Is matches no matter which layer created the error.
	ErrNotLeader = store.ErrNotLeader

	// ErrLeaderNotFound is returned when the leader address is unknown.
	// It is an alias for store.ErrLeaderNotFound.
	ErrLeaderNotFound = store.ErrLeaderNotFound

	// ErrNodeNotFound is returned when a node referenced by ID is not
	// found in the cluster.
	ErrNodeNotFound = store.ErrNodeNotFound

	// ErrUnauthorized is returned when the remote node rejects credentials.
	ErrUnauthorized = errors.New("unauthorized")
)

var (
	stats = metrics.NewMap("proxy")

	numRemoteRemoveNode       = stats.Counter("remote_remove_node", metrics.Count, "Successful node removal requests forwarded to the leader.")
	numRemoteDemoteNode       = stats.Counter("remote_demote_node", metrics.Count, "Successful node demotion requests forwarded to the leader.")
	numRemotePromoteNode      = stats.Counter("remote_promote_node", metrics.Count, "Successful node promotion requests forwarded to the leader.")
	numRemoteLoads            = stats.Counter("remote_loads", metrics.Count, "Successful database loads forwarded to the leader.")
	numRemoteStepdowns        = stats.Counter("remote_stepdowns", metrics.Count, "Successful stepdown requests forwarded to the leader.")
	numRemoteExecutions       = stats.Counter("remote_executions", metrics.Count, "Successful execute requests forwarded to the leader.")
	numRemoteExecutionsFailed = stats.Counter("remote_executions_failed", metrics.Count, "Failed execute requests forwarded to the leader.")
	numRemoteQueries          = stats.Counter("remote_queries", metrics.Count, "Successful queries forwarded to the leader.")
	numRemoteQueriesFailed    = stats.Counter("remote_queries_failed", metrics.Count, "Failed queries forwarded to the leader.")
	numRemoteRequests         = stats.Counter("remote_requests", metrics.Count, "Successful unified requests forwarded to the leader.")
	numRemoteRequestsFailed   = stats.Counter("remote_requests_failed", metrics.Count, "Failed unified requests forwarded to the leader.")
)

// ResetStats resets the expvar stats for this module. Mostly for test purposes.
func ResetStats() {
	stats.Reset()
}

// Store defines the local database operations needed by the proxy.
type Store interface {
	Execute(ctx context.Context, er *proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, uint64, error)
	Query(ctx context.Context, qr *proto.QueryRequest) ([]*proto.QueryRows, proto.ConsistencyLevel, uint64, error)
	Request(ctx context.Context, eqr *proto.ExecuteQueryRequest) ([]*proto.ExecuteQueryResponse, uint64, uint64, error)
	Load(ctx context.Context, lr *proto.LoadRequest) error
	Remove(ctx context.Context, rn *proto.RemoveNodeRequest) error
	Demote(ctx context.Context, dn *proto.DemoteNodeRequest) error
	Promote(ctx context.Context, pn *proto.PromoteNodeRequest) error
	Stepdown(wait bool, id string) error
	LeaderAddr() (string, error)
}

// Cluster defines operations for forwarding requests to the leader.
type Cluster interface {
	Execute(ctx context.Context, er *proto.ExecuteRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration, retries int) ([]*proto.ExecuteQueryResponse, uint64, error)
	Query(ctx context.Context, qr *proto.QueryRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration, retries int) ([]*proto.QueryRows, uint64, error)
	Request(ctx context.Context, eqr *proto.ExecuteQueryRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration, retries int) ([]*proto.ExecuteQueryResponse, uint64, uint64, error)
	Load(ctx context.Context, lr *proto.LoadRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration, retries int) error
	RemoveNode(ctx context.Context, rn *proto.RemoveNodeRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration) error
	DemoteNode(ctx context.Context, dn *proto.DemoteNodeRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration) error
	PromoteNode(ctx context.Context, pn *proto.PromoteNodeRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration) error
	Stepdown(ctx context.Context, sr *proto.StepdownRequest, nodeAddr string, creds *clstrPB.Credentials, timeout time.Duration) error
}

// Proxy handles try-local-then-forward-to-leader logic.
type Proxy struct {
	store   Store
	cluster Cluster

	mu      sync.RWMutex
	apiAddr string
}

// New returns a new Proxy instance.
func New(store Store, cluster Cluster) *Proxy {
	return &Proxy{
		store:   store,
		cluster: cluster,
	}
}

// SetAPIAddr sets the API address the proxy is aware of.
func (p *Proxy) SetAPIAddr(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.apiAddr = addr
}

// GetAPIAddr returns the previously-set API address.
func (p *Proxy) GetAPIAddr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.apiAddr
}

// Execute executes statements that modify the database. If the local store
// returns ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
func (p *Proxy) Execute(ctx context.Context, er *proto.ExecuteRequest, creds *clstrPB.Credentials,
	timeout time.Duration, retries int, noForward bool) ([]*proto.ExecuteQueryResponse, uint64, string, error) {

	results, raftIndex, err := p.store.Execute(ctx, er)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return nil, 0, "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return nil, 0, "", addrErr
		}
		results, raftIndex, err = p.cluster.Execute(ctx, er, addr, creds, timeout, retries)
		if err != nil {
			numRemoteExecutionsFailed.Add(1)
			return nil, 0, "", wrapIfUnauthorized(err)
		}
		numRemoteExecutions.Add(1)
		return results, raftIndex, addr, nil
	}
	return results, raftIndex, p.GetAPIAddr(), err
}

// Query executes read-only queries. If the local store returns ErrNotLeader
// and noForward is false, the request is forwarded to the current leader.
// The ConsistencyLevel return value from Store.Query is dropped.
func (p *Proxy) Query(ctx context.Context, qr *proto.QueryRequest, creds *clstrPB.Credentials,
	timeout time.Duration, retries int, noForward bool) ([]*proto.QueryRows, uint64, string, error) {

	results, _, raftIndex, err := p.store.Query(ctx, qr)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return nil, 0, "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return nil, 0, "", addrErr
		}
		results, raftIndex, err = p.cluster.Query(ctx, qr, addr, creds, timeout, retries)
		if err != nil {
			numRemoteQueriesFailed.Add(1)
			return nil, 0, "", wrapIfUnauthorized(err)
		}
		numRemoteQueries.Add(1)
		return results, raftIndex, addr, nil
	}
	return results, raftIndex, p.GetAPIAddr(), err
}

// Request processes a unified execute-query request. If the local store
// returns ErrNotLeader and noForward is false, the request is forwarded
// to the current leader.
func (p *Proxy) Request(ctx context.Context, eqr *proto.ExecuteQueryRequest, creds *clstrPB.Credentials,
	timeout time.Duration, retries int, noForward bool) ([]*proto.ExecuteQueryResponse, uint64, uint64, string, error) {

	results, seq, raftIndex, err := p.store.Request(ctx, eqr)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return nil, 0, 0, "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return nil, 0, 0, "", addrErr
		}
		results, seq, raftIndex, err = p.cluster.Request(ctx, eqr, addr, creds, timeout, retries)
		if err != nil {
			numRemoteRequestsFailed.Add(1)
			return nil, 0, 0, "", wrapIfUnauthorized(err)
		}
		numRemoteRequests.Add(1)
		return results, seq, raftIndex, addr, nil
	}
	return results, seq, raftIndex, p.GetAPIAddr(), err
}

// Load loads a SQLite file into the cluster. If the local store returns
// ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
func (p *Proxy) Load(ctx context.Context, lr *proto.LoadRequest, creds *clstrPB.Credentials,
	timeout time.Duration, retries int, noForward bool) (string, error) {

	err := p.store.Load(ctx, lr)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return "", addrErr
		}
		err = p.cluster.Load(ctx, lr, addr, creds, timeout, retries)
		if err != nil {
			return "", wrapIfUnauthorized(err)
		}
		numRemoteLoads.Add(1)
		return addr, nil
	}
	return p.GetAPIAddr(), err
}

// Remove removes a node from the cluster. If the local store returns
// ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
func (p *Proxy) Remove(ctx context.Context, rn *proto.RemoveNodeRequest, creds *clstrPB.Credentials,
	timeout time.Duration, noForward bool) (string, error) {

	err := p.store.Remove(ctx, rn)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return "", addrErr
		}
		err = p.cluster.RemoveNode(ctx, rn, addr, creds, timeout)
		if err != nil {
			return "", wrapIfUnauthorized(err)
		}
		numRemoteRemoveNode.Add(1)
		return addr, nil
	}
	return p.GetAPIAddr(), err
}

// Demote demotes a voting node to a non-voter. If the local store returns
// ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
func (p *Proxy) Demote(ctx context.Context, dn *proto.DemoteNodeRequest, creds *clstrPB.Credentials,
	timeout time.Duration, noForward bool) (string, error) {

	err := p.store.Demote(ctx, dn)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return "", addrErr
		}
		err = p.cluster.DemoteNode(ctx, dn, addr, creds, timeout)
		if err != nil {
			return "", wrapRemoteNodeError(err)
		}
		numRemoteDemoteNode.Add(1)
		return addr, nil
	}
	return p.GetAPIAddr(), err
}

// Promote promotes a non-voting node to a voter. If the local store returns
// ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
func (p *Proxy) Promote(ctx context.Context, pn *proto.PromoteNodeRequest, creds *clstrPB.Credentials,
	timeout time.Duration, noForward bool) (string, error) {

	err := p.store.Promote(ctx, pn)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return "", addrErr
		}
		err = p.cluster.PromoteNode(ctx, pn, addr, creds, timeout)
		if err != nil {
			return "", wrapRemoteNodeError(err)
		}
		numRemotePromoteNode.Add(1)
		return addr, nil
	}
	return p.GetAPIAddr(), err
}

// Stepdown triggers leader stepdown. If the local store returns
// ErrNotLeader and noForward is false, the request is forwarded to
// the current leader.
//
// If id is non-empty, then an attempt will be made to transfer
// leadership to that node.
func (p *Proxy) Stepdown(ctx context.Context, wait bool, id string, creds *clstrPB.Credentials,
	timeout time.Duration, noForward bool) (string, error) {

	err := p.store.Stepdown(wait, id)
	if errors.Is(err, store.ErrNotLeader) {
		if noForward {
			return "", ErrNotLeader
		}
		addr, addrErr := p.leaderAddr()
		if addrErr != nil {
			return "", addrErr
		}
		sr := &proto.StepdownRequest{
			Id:   id,
			Wait: wait,
		}
		err = p.cluster.Stepdown(ctx, sr, addr, creds, timeout)
		if err != nil {
			return "", wrapRemoteNodeError(err)
		}
		numRemoteStepdowns.Add(1)
		return addr, nil
	}
	return p.GetAPIAddr(), err
}

// leaderAddr returns the Raft address of the current leader. Returns
// ErrLeaderNotFound if the address is empty.
func (p *Proxy) leaderAddr() (string, error) {
	addr, err := p.store.LeaderAddr()
	if err != nil {
		return "", err
	}
	if addr == "" {
		return "", ErrLeaderNotFound
	}
	return addr, nil
}

// wrapRemoteNodeError restores the sentinel for an error returned by a
// remote node-management operation. The remote node's error arrives as a
// bare string, so it is matched by message.
func wrapRemoteNodeError(err error) error {
	if err == nil {
		return nil
	}
	if err.Error() == ErrNodeNotFound.Error() {
		return ErrNodeNotFound
	}
	return wrapIfUnauthorized(err)
}

// wrapIfUnauthorized wraps an error as ErrUnauthorized if the error
// message is "unauthorized", allowing callers to use errors.Is().
func wrapIfUnauthorized(err error) error {
	if err == nil {
		return nil
	}
	if err.Error() == "unauthorized" {
		return ErrUnauthorized
	}
	return err
}
