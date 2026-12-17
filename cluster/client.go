package cluster

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/rqlite/rqlite/v10/auth"
	"github.com/rqlite/rqlite/v10/cluster/proto"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/progress"
	"github.com/rqlite/rqlite/v10/internal/rtls"
	"github.com/rqlite/rqlite/v10/tcp"
	"github.com/rqlite/rqlite/v10/tcp/pool"
	pb "google.golang.org/protobuf/proto"
)

const (
	maxPoolCapacity   = 64
	defaultMaxRetries = 0
	noRetries         = 0
	maxRedirects      = 10

	protoBufferLengthSize = 8
)

// CreateRaftDialer creates a dialer for connecting to other nodes' Raft service. If the cert and
// key arguments are not set, then the returned dialer will not use TLS. If they are set then
// the dialer will use TLS. A started CertMonitor will also be returned. The caller is responsible
// for stopping the CertMonitor when the Dialer is no longer needed. The serverName argument is used
// to validate the server certificate. If Insecure is true, then the dialer will not validate the
// server certificate.
func CreateRaftDialer(cert, key, caCert, serverName string, Insecure bool) (*tcp.Dialer, error) {
	var dialerTLSConfig *tls.Config
	var err error
	var cr *rtls.CertReloader
	if cert != "" || key != "" {
		cr, err = rtls.NewCertReloader(cert, key)
		if err != nil {
			return nil, fmt.Errorf("failed to create TLS config for Raft dialer: %s", err.Error())
		}
		dialerTLSConfig, err = rtls.CreateClientConfigWithFunc(cr.GetCertificate, caCert, serverName, Insecure)
		if err != nil {
			return nil, fmt.Errorf("failed to create TLS config for Raft dialer: %s", err.Error())
		}
	}
	return tcp.NewDialer(MuxRaftHeader, dialerTLSConfig), nil
}

// CredentialsFor returns a Credentials instance for the given username, or nil if
// the given CredentialsStore is nil, or the username is not found.
func CredentialsFor(credStr *auth.CredentialsStore, username string) *proto.Credentials {
	if credStr == nil {
		return nil
	}
	pw, ok := credStr.Password(username)
	if !ok {
		return nil
	}
	return &proto.Credentials{
		Username: username,
		Password: pw,
	}
}

// Client allows communicating with a remote node.
type Client struct {
	dialer  Dialer
	timeout time.Duration

	localMu       sync.RWMutex
	localNodeAddr string
	localServ     *Service
	localVersion  string

	poolMu sync.RWMutex
	pools  map[string]pool.Pool
}

// NewClient returns a client instance for talking to a remote node.
// Commands are sent exactly once unless the caller asks for retries; see
// retry for what a retry can mean for a write. Cluster management
// operations such as joining and removing nodes are never retried, to
// make it clear to the operator that the operation failed. In addition,
// higher-level code will usually retry these operations.
func NewClient(dl Dialer, t time.Duration) *Client {
	return &Client{
		dialer:  dl,
		timeout: t,
		pools:   make(map[string]pool.Pool),
	}
}

// SetLocal informs the client instance of the node address for the node
// using this client. Along with the Service instance it allows this
// client to serve requests for this node locally without the network hop.
func (c *Client) SetLocal(nodeAddr string, serv *Service) error {
	c.localMu.Lock()
	defer c.localMu.Unlock()
	c.localNodeAddr = nodeAddr
	c.localServ = serv
	return nil
}

// SetLocalVersion informs the client instance of the version of the software
// running on this node. This is used so the client can serve this information
// quickly.
func (c *Client) SetLocalVersion(version string) error {
	c.localMu.Lock()
	defer c.localMu.Unlock()
	c.localVersion = version
	return nil
}

// GetLocalVersion retrieves the version of the software running on this node.
func (c *Client) GetLocalVersion() string {
	c.localMu.RLock()
	defer c.localMu.RUnlock()
	return c.localVersion
}

// GetNodeMeta retrieves metadata for the node at nodeAddr
func (c *Client) GetNodeMeta(ctx context.Context, nodeAddr string, retries int, timeout time.Duration) (*proto.NodeMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.localMu.RLock()
	defer c.localMu.RUnlock()
	if c.localNodeAddr == nodeAddr && c.localServ != nil {
		// Serve it locally!
		stats.Add(numGetNodeAPIRequestLocal, 1)
		return &proto.NodeMeta{
			Url:     c.localServ.GetNodeAPIURL(),
			Version: c.localVersion, // localMu is already held, don't re-lock via GetLocalVersion.
		}, nil
	}

	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_GET_NODE_META,
	}
	a := &proto.NodeMeta{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numGetNodeAPIRequestRetries, int64(nr))
	if err != nil {
		return nil, err
	}
	if a.Version == "" {
		// Handle nodes running older code.
		a.Version = "unknown"
	}
	return a, nil
}

// GetCommitIndex retrieves the commit index for the node at nodeAddr
func (c *Client) GetCommitIndex(ctx context.Context, nodeAddr string, retries int, timeout time.Duration) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_GET_NODE_META,
	}
	a := &proto.NodeMeta{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numGetNodeAPIRequestRetries, int64(nr))
	if err != nil {
		return 0, err
	}
	return a.CommitIndex, nil
}

// Execute performs an Execute on a remote node. If creds is nil, then
// no credential information will be included in the Execute request to the
// remote node.
func (c *Client) Execute(ctx context.Context, er *command.ExecuteRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration, retries int) ([]*command.ExecuteQueryResponse, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_EXECUTE,
		Request: &proto.Command_ExecuteRequest{
			ExecuteRequest: er,
		},
		Credentials: creds,
	}
	a := &proto.CommandExecuteResponse{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numClientExecuteRetries, int64(nr))
	if err != nil {
		return nil, 0, err
	}

	if a.Error != "" {
		return nil, 0, errors.New(a.Error)
	}
	return a.Response, a.RaftIndex, nil
}

// Query performs a Query on a remote node. If creds is nil, then
// no credential information will be included in the Query request to the
// remote node.
func (c *Client) Query(ctx context.Context, qr *command.QueryRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration, retries int) ([]*command.QueryRows, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_QUERY,
		Request: &proto.Command_QueryRequest{
			QueryRequest: qr,
		},
		Credentials: creds,
	}
	a := &proto.CommandQueryResponse{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numClientQueryRetries, int64(nr))
	if err != nil {
		return nil, 0, err
	}

	if a.Error != "" {
		return nil, 0, errors.New(a.Error)
	}
	return a.Rows, a.RaftIndex, nil
}

// Request performs an ExecuteQuery on a remote node. If creds is nil, then
// no credential information will be included in the ExecuteQuery request to the
// remote node.
func (c *Client) Request(ctx context.Context, r *command.ExecuteQueryRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration, retries int) ([]*command.ExecuteQueryResponse, uint64, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_REQUEST,
		Request: &proto.Command_ExecuteQueryRequest{
			ExecuteQueryRequest: r,
		},
		Credentials: creds,
	}
	a := &proto.CommandRequestResponse{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numClientRequestRetries, int64(nr))
	if err != nil {
		return nil, 0, 0, err
	}

	if a.Error != "" {
		return nil, 0, 0, errors.New(a.Error)
	}
	return a.Response, a.NumRW, a.RaftIndex, nil
}

// Backup retrieves a backup from a remote node and writes to the io.Writer.
// If creds is nil, then no credential information will be included in the
// Backup request to the remote node. Function returns the number of bytes
// written to w, including any bytes written before an error.
func (c *Client) Backup(ctx context.Context, br *command.BackupRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration, w io.Writer) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	conn, err := c.dial(nodeAddr)
	if err != nil {
		return 0, err
	}
	defer conn.Close()

	command := &proto.Command{
		Type:                  proto.Command_COMMAND_TYPE_BACKUP_STREAM,
		SupportsSha256Trailer: true,
		Request: &proto.Command_BackupRequest{
			BackupRequest: br,
		},
		Credentials: creds,
	}

	if err := writeCommand(conn, command, timeout); err != nil {
		handleConnError(conn)
		return 0, err
	}

	p, err := readResponse(conn, timeout)
	if err != nil {
		handleConnError(conn)
		return 0, err
	}

	a := &proto.CommandBackupResponse{}
	err = pb.Unmarshal(p, a)
	if err != nil {
		handleConnError(conn)
		return 0, err
	}
	if a.Error != "" {
		// The service ends the connection after any error reply to a
		// backup stream request, so this connection must not be reused.
		handleConnError(conn)
		return 0, errors.New(a.Error)
	}

	var r io.Reader = conn
	if a.Sha256Trailer {
		r = newBackupReader(conn)
	}
	var n int64
	switch {
	case !br.Compress:
		n, err = copyGzipBackup(w, r, a.Sha256Trailer)
	case a.Sha256Trailer:
		n, err = io.Copy(w, r)
	default:
		// Legacy servers keep the connection open. Forward the original
		// bytes while decoding just to locate the end of the gzip member.
		cw := progress.NewCountingWriter(w)
		_, err = copyGzipBackup(io.Discard, io.TeeReader(r, cw), false)
		n = cw.Count()
	}
	if err != nil || a.CloseConnection || a.Sha256Trailer {
		handleConnError(conn)
	}
	return int(n), err
}

func copyGzipBackup(w io.Writer, r io.Reader, trailer bool) (int64, error) {
	gzr, err := gzip.NewReader(r)
	if err != nil {
		return 0, err
	}
	defer gzr.Close()
	// Reading past the gzip member forces backupReader to verify the
	// digest at EOF. Legacy streams end at the first member instead.
	gzr.Multistream(trailer)
	return io.Copy(w, gzr)
}

// backupReader holds back the last sha256.Size bytes of a backup stream.
// It returns EOF only after verifying the trailer against the gzip bytes.
type backupReader struct {
	r *bufio.Reader
	h hash.Hash
}

func newBackupReader(r io.Reader) *backupReader {
	return &backupReader{r: bufio.NewReaderSize(r, 32*1024), h: sha256.New()}
}

func (b *backupReader) Read(p []byte) (int, error) {
	tail, err := b.r.Peek(sha256.Size + 1)
	if err == io.EOF {
		if len(tail) < sha256.Size {
			return 0, io.ErrUnexpectedEOF
		}
		if !bytes.Equal(tail, b.h.Sum(nil)) {
			return 0, errors.New("backup SHA-256 checksum mismatch")
		}
		return 0, io.EOF
	}
	if err != nil {
		return 0, err
	}
	n, err := b.r.Read(p[:min(len(p), b.r.Buffered()-sha256.Size)])
	b.h.Write(p[:n])
	return n, err
}

// Load loads a SQLite file into the database. If creds is nil, then no
// credential information will be included in the Load request to the remote node.
func (c *Client) Load(ctx context.Context, lr *command.LoadRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration, retries int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_LOAD,
		Request: &proto.Command_LoadRequest{
			LoadRequest: lr,
		},
		Credentials: creds,
	}
	a := &proto.CommandLoadResponse{}
	nr, err := c.retry(ctx, command, nodeAddr, timeout, retries, a)
	stats.Add(numClientLoadRetries, int64(nr))
	if err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// RemoveNode removes a node from the cluster. If creds is nil, then no
// credential information will be included in the RemoveNode request to the
// remote node.
func (c *Client) RemoveNode(ctx context.Context, rn *command.RemoveNodeRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_REMOVE_NODE,
		Request: &proto.Command_RemoveNodeRequest{
			RemoveNodeRequest: rn,
		},
		Credentials: creds,
	}
	a := &proto.CommandRemoveNodeResponse{}
	if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// DemoteNode demotes a voting node to a non-voter in the cluster. If creds is
// nil, then no credential information will be included in the DemoteNode
// request to the remote node.
func (c *Client) DemoteNode(ctx context.Context, dn *command.DemoteNodeRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_DEMOTE_NODE,
		Request: &proto.Command_DemoteNodeRequest{
			DemoteNodeRequest: dn,
		},
		Credentials: creds,
	}
	a := &proto.CommandDemoteNodeResponse{}
	if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// PromoteNode promotes a non-voting node to a voter in the cluster. If creds
// is nil, then no credential information will be included in the PromoteNode
// request to the remote node.
func (c *Client) PromoteNode(ctx context.Context, pn *command.PromoteNodeRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_PROMOTE_NODE,
		Request: &proto.Command_PromoteNodeRequest{
			PromoteNodeRequest: pn,
		},
		Credentials: creds,
	}
	a := &proto.CommandPromoteNodeResponse{}
	if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// Stepdown triggers leader stepdown on a remote node. If creds is nil, then no
// credential information will be included in the Stepdown request to the
// remote node.
func (c *Client) Stepdown(ctx context.Context, sr *command.StepdownRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_STEPDOWN,
		Request: &proto.Command_StepdownRequest{
			StepdownRequest: sr,
		},
		Credentials: creds,
	}
	a := &proto.CommandStepdownResponse{}
	if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// Notify notifies a remote node that this node is ready to bootstrap.
// If creds is nil, then no credential information will be included in
// the Notify request to the remote node.
func (c *Client) Notify(ctx context.Context, nr *command.NotifyRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	command := &proto.Command{
		Type: proto.Command_COMMAND_TYPE_NOTIFY,
		Request: &proto.Command_NotifyRequest{
			NotifyRequest: nr,
		},
		Credentials: creds,
	}
	a := &proto.CommandNotifyResponse{}
	if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
		return err
	}

	if a.Error != "" {
		return errors.New(a.Error)
	}
	return nil
}

// Join joins this node to a cluster at the remote address nodeAddr.
// If creds is nil, then no credential information will be included in
// the Join request to the remote node.
func (c *Client) Join(ctx context.Context, jr *command.JoinRequest, nodeAddr string, creds *proto.Credentials, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i := 0; i < maxRedirects; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		command := &proto.Command{
			Type: proto.Command_COMMAND_TYPE_JOIN,
			Request: &proto.Command_JoinRequest{
				JoinRequest: jr,
			},
			Credentials: creds,
		}
		a := &proto.CommandJoinResponse{}
		if err := c.roundTrip(nodeAddr, command, timeout, a); err != nil {
			return err
		}

		if a.Error != "" {
			if a.Error == "not leader" {
				if a.Leader == "" {
					return errors.New("no leader")
				}
				nodeAddr = a.Leader
				continue
			}
			return errors.New(a.Error)
		}
		return nil
	}
	return errors.New("max redirects exceeded")
}

// BroadcastHWM performs a broadcast to all specified nodes.
func (c *Client) BroadcastHWM(ctx context.Context, hwm uint64, creds *proto.Credentials, retries int, timeout time.Duration, nodeAddr ...string) (map[string]*proto.HighwaterMarkUpdateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(nodeAddr) == 0 {
		return map[string]*proto.HighwaterMarkUpdateResponse{}, nil
	}

	// Get local node address for the broadcast request
	c.localMu.RLock()
	localAddr := c.localNodeAddr
	c.localMu.RUnlock()

	// Create the broadcast request
	br := &proto.HighwaterMarkUpdateRequest{
		NodeId:        localAddr,
		HighwaterMark: hwm,
	}

	// Channel to collect results
	type result struct {
		resp *proto.HighwaterMarkUpdateResponse
		addr string
		err  error
	}

	resultChan := make(chan result, len(nodeAddr))

	// Launch goroutines for parallel requests
	for _, addr := range nodeAddr {
		go func(nodeAddress string) {
			// Check context before starting
			if err := ctx.Err(); err != nil {
				resultChan <- result{resp: nil, addr: nodeAddress, err: err}
				return
			}

			// Create the command
			command := &proto.Command{
				Type: proto.Command_COMMAND_TYPE_HIGHWATER_MARK_UPDATE,
				Request: &proto.Command_HighwaterMarkUpdateRequest{
					HighwaterMarkUpdateRequest: br,
				},
				Credentials: creds,
			}

			// Attempt with retries
			var lastErr error
			for attempt := 0; attempt <= retries; attempt++ {
				resp := &proto.HighwaterMarkUpdateResponse{}
				if err := c.roundTrip(nodeAddress, command, timeout, resp); err != nil {
					lastErr = err
					continue
				}

				// Success
				resultChan <- result{resp: resp, addr: nodeAddress, err: nil}
				return
			}

			// All retries failed
			resultChan <- result{resp: nil, addr: nodeAddress, err: lastErr}
		}(addr)
	}

	// Collect results with timeout
	responses := make(map[string]*proto.HighwaterMarkUpdateResponse)
	collected := 0

	timeoutChan := time.After(timeout)

	for collected < len(nodeAddr) {
		select {
		case res := <-resultChan:
			if res.err != nil {
				responses[res.addr] = &proto.HighwaterMarkUpdateResponse{Error: res.err.Error()}
			} else {
				responses[res.addr] = res.resp
			}
			collected++
		case <-ctx.Done():
			// Context canceled, fill remaining responses with context error
			for _, addr := range nodeAddr {
				if _, exists := responses[addr]; !exists {
					responses[addr] = &proto.HighwaterMarkUpdateResponse{Error: ctx.Err().Error()}
				}
			}
			collected = len(nodeAddr)
		case <-timeoutChan:
			// Timeout reached, fill remaining responses with timeout errors
			for _, addr := range nodeAddr {
				if _, exists := responses[addr]; !exists {
					responses[addr] = &proto.HighwaterMarkUpdateResponse{Error: "timeout"}
				}
			}
			collected = len(nodeAddr)
		}
	}

	return responses, nil
}

// Stats returns stats on the Client instance
func (c *Client) Stats() (map[string]any, error) {
	c.localMu.RLock()
	localNodeAddr := c.localNodeAddr
	c.localMu.RUnlock()

	c.poolMu.RLock()
	defer c.poolMu.RUnlock()

	stats := map[string]any{
		"timeout":         c.timeout.String(),
		"local_node_addr": localNodeAddr,
	}

	if (len(c.pools)) == 0 {
		return stats, nil
	}

	poolStats := make(map[string]any, len(c.pools))
	for k, v := range c.pools {
		s, err := v.Stats()
		if err != nil {
			return nil, err
		}
		poolStats[k] = s
	}
	stats["conn_pool_stats"] = poolStats
	return stats, nil
}

// dial returns a connection to the node at nodeAddr from that node's pool,
// creating the pool first if this is the first time the node is dialed.
func (c *Client) dial(nodeAddr string) (net.Conn, error) {
	var pl pool.Pool
	var ok bool

	c.poolMu.RLock()
	pl, ok = c.pools[nodeAddr]
	c.poolMu.RUnlock()

	// Do we need a new pool for the given address?
	if !ok {
		if err := func() error {
			c.poolMu.Lock()
			defer c.poolMu.Unlock()
			pl, ok = c.pools[nodeAddr]
			if ok {
				return nil // Pool was inserted just after we checked.
			}

			// New pool is needed for given address.
			factory := func() (net.Conn, error) { return c.dialer.Dial(nodeAddr, c.timeout) }
			p, err := pool.NewChannelPool(maxPoolCapacity, factory)
			if err != nil {
				return err
			}
			c.pools[nodeAddr] = p
			pl = p
			return nil
		}(); err != nil {
			return nil, err
		}
	}

	return pl.Get()
}

// roundTrip sends command to the node at nodeAddr over a pooled connection and
// unmarshals the reply into resp. A connection that fails during the exchange
// is marked unusable so the pool discards it instead of reusing it.
func (c *Client) roundTrip(nodeAddr string, command *proto.Command, timeout time.Duration, resp pb.Message) error {
	conn, err := c.dial(nodeAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	p, err := writeCommandReadResponse(conn, command, timeout)
	if err != nil {
		handleConnError(conn)
		return err
	}
	if err := pb.Unmarshal(p, resp); err != nil {
		return fmt.Errorf("protobuf unmarshal: %w", err)
	}
	if r, ok := resp.(interface{ GetCloseConnection() bool }); ok && r.GetCloseConnection() {
		handleConnError(conn)
	}
	return nil
}

// retry sends command to the node at nodeAddr, unmarshaling the reply into
// resp, and on failure sends it again up to maxRetries more times. It returns
// the number of times the command was re-sent.
//
// With maxRetries of zero the command is sent exactly once. If that attempt
// fails -- whether the dial, the write, the read, or parsing the reply -- the
// error goes back to the caller, who cannot know whether the remote node
// acted on the command. A caller that asks for retries accepts that a command
// the remote node did act on, but whose reply was lost, is sent again, so a
// write may be applied more than once.
func (c *Client) retry(ctx context.Context, command *proto.Command, nodeAddr string, timeout time.Duration, maxRetries int, resp pb.Message) (int, error) {
	nRetries := 0
	for {
		if err := ctx.Err(); err != nil {
			return nRetries, err
		}
		err := c.roundTrip(nodeAddr, command, timeout, resp)
		// nRetries is the number of re-sends made so far, which the caller
		// records in its stats, so it is checked before it is bumped: when the
		// budget is spent, or the context is done, no re-send follows and the
		// count must not grow.
		if err == nil || nRetries >= maxRetries || ctx.Err() != nil {
			return nRetries, err
		}
		nRetries++
		stats.Add(numClientRetries, 1)
	}
}

func writeCommandReadResponse(conn net.Conn, c *proto.Command, timeout time.Duration) (buf []byte, retErr error) {
	if err := writeCommand(conn, c, timeout); err != nil {
		return nil, err
	}
	return readResponse(conn, timeout)
}

func writeCommand(conn net.Conn, c *proto.Command, timeout time.Duration) error {
	p, err := pb.Marshal(c)
	if err != nil {
		return fmt.Errorf("command marshal: %w", err)
	}

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}

	// Write length of Protobuf
	b := make([]byte, protoBufferLengthSize)
	binary.LittleEndian.PutUint64(b[0:], uint64(len(p)))
	_, err = conn.Write(b)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			stats.Add(numClientWriteTimeouts, 1)
		}
		return fmt.Errorf("write length: %w", err)
	}
	// Write actual protobuf.
	_, err = conn.Write(p)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			stats.Add(numClientWriteTimeouts, 1)
		}
		return fmt.Errorf("write protobuf bytes: %w", err)
	}
	return nil
}

func readResponse(conn net.Conn, timeout time.Duration) (buf []byte, retErr error) {
	defer func() {
		// Connecting to an open port, but not a rqlite Raft API, may cause a panic
		// when the system tries to read the response. This is a workaround.
		if r := recover(); r != nil {
			retErr = fmt.Errorf("panic reading response from node: %v", r)
		}
	}()

	// Read length of incoming response.
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	b := make([]byte, protoBufferLengthSize)
	_, err := io.ReadFull(conn, b)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			stats.Add(numClientReadTimeouts, 1)
		}
		return nil, fmt.Errorf("read protobuf length: %w", err)
	}
	sz := binary.LittleEndian.Uint64(b[0:])

	// Read in the actual response.
	p := make([]byte, sz)
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	_, err = io.ReadFull(conn, p)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			stats.Add(numClientReadTimeouts, 1)
		}
		return nil, fmt.Errorf("read protobuf bytes: %w", err)
	}
	return p, nil
}

func handleConnError(conn net.Conn) {
	if pc, ok := conn.(*pool.Conn); ok {
		pc.MarkUnusable()
	}
}
