package cluster

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rqlite/rqlite/v10/auth"
	"github.com/rqlite/rqlite/v10/cluster/proto"
	command "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/metrics"
	"github.com/rqlite/rqlite/v10/internal/rsum"
	"github.com/rqlite/rqlite/v10/internal/rsync"
	pb "google.golang.org/protobuf/proto"
)

// ErrServiceOpen is returned when the service is already open.
var ErrServiceOpen = errors.New("service already open")

var (
	stats = metrics.NewMap("cluster")

	numGetNodeAPIRequest   = stats.Counter("num_get_node_api_req", metrics.Count, "Node metadata requests received.")
	numGetNodeAPIResponse  = stats.Counter("num_get_node_api_resp", metrics.Count, "Node metadata responses sent.")
	numExecuteRequest      = stats.Counter("num_execute_req", metrics.Count, "Execute requests received.")
	numQueryRequest        = stats.Counter("num_query_req", metrics.Count, "Query requests received.")
	numRequestRequest      = stats.Counter("num_request_req", metrics.Count, "Unified execute-query requests received.")
	numBackupRequest       = stats.Counter("num_backup_req", metrics.Count, "Backup requests received, including streaming backups.")
	numLoadRequest         = stats.Counter("num_load_req", metrics.Count, "Database load requests received.")
	numRemoveNodeRequest   = stats.Counter("num_remove_node_req", metrics.Count, "Node removal requests received.")
	numDemoteNodeRequest   = stats.Counter("num_demote_node_req", metrics.Count, "Node demotion requests received.")
	numPromoteNodeRequest  = stats.Counter("num_promote_node_req", metrics.Count, "Node promotion requests received.")
	numNotifyRequest       = stats.Counter("num_notify_req", metrics.Count, "Cluster formation notifications received.")
	numJoinRequest         = stats.Counter("num_join_req", metrics.Count, "Cluster join requests received.")
	numStepdownRequest     = stats.Counter("num_stepdown_req", metrics.Count, "Leader stepdown requests received.")
	numBroadcastHWMRequest = stats.Counter("num_broadcast_hwm_req", metrics.Count, "High watermark updates received.")
	numHWMUpdateDropped    = stats.Counter("num_hwm_update_dropped", metrics.Count, "High watermark updates dropped because the receiver channel was full.")
	numConnRejected        = stats.Counter("num_conn_rejected", metrics.Count, "Connections rejected at the concurrent connection limit.")
	numRequestTooLarge     = stats.Counter("num_request_too_large", metrics.Count, "Requests exceeding the maximum request size.")
	numConnShortRead       = stats.Counter("num_conn_short_read", metrics.Count, "Incomplete reads of cluster request data.")
	numUnauthorizedRequest = stats.Counter("num_unauthorized_req", metrics.Count, "Cluster requests rejected by authorization checks.")

	numClientRetries            = stats.Counter("num_client_retries", metrics.Count, "Cluster commands resent by the client.")
	numGetNodeAPIRequestRetries = stats.Counter("num_get_node_api_req_retries", metrics.Count, "Retries of node metadata requests.")
	numClientLoadRetries        = stats.Counter("num_client_load_retries", metrics.Count, "Retries of database load requests.")
	numClientExecuteRetries     = stats.Counter("num_client_execute_retries", metrics.Count, "Retries of execute requests.")
	numClientQueryRetries       = stats.Counter("num_client_query_retries", metrics.Count, "Retries of query requests.")
	numClientRequestRetries     = stats.Counter("num_client_request_retries", metrics.Count, "Retries of unified execute-query requests.")
	numClientReadTimeouts       = stats.Counter("num_client_read_timeouts", metrics.Count, "Cluster client reads that timed out.")
	numClientWriteTimeouts      = stats.Counter("num_client_write_timeouts", metrics.Count, "Cluster client writes that timed out.")

	// Client stats for this package.
	numGetNodeAPIRequestLocal = stats.Counter("num_get_node_api_req_local", metrics.Count, "Node metadata lookups served locally.")
)

const (
	// MuxRaftHeader is the byte used to indicate internode Raft communications.
	MuxRaftHeader = 1

	// MuxClusterHeader is the byte used to request internode cluster state information.
	MuxClusterHeader = 2 // Cluster state communications

	// connReadTimeout is the maximum time to wait for data on a
	// connection. If no data is received within this period, the
	// connection is closed, preventing stalled clients from holding
	// goroutines indefinitely.
	connReadTimeout = 30 * time.Second

	// maxConcurrentConns bounds the number of connections the service handles
	// concurrently, preventing connection floods from spawning unbounded goroutines.
	maxConcurrentConns = 512

	// DefaultMaxRequestSize is the default maxiumum request size that may be placed on the wire.
	DefaultMaxRequestSize = 1024 * 1024 * 1024
)

// ResetStats resets the expvar stats for this module. Mostly for test purposes.
func ResetStats() {
	stats.Reset()
}

// Dialer is the interface dialers must implement.
type Dialer interface {
	// Dial is used to create a connection to a service listening
	// on an address.
	Dial(address string, timeout time.Duration) (net.Conn, error)
}

// Database is the interface any queryable system must implement
type Database interface {
	// Execute executes a slice of SQL statements.
	Execute(ctx context.Context, er *command.ExecuteRequest) ([]*command.ExecuteQueryResponse, uint64, error)

	// Query executes a slice of queries, each of which returns rows.
	Query(ctx context.Context, qr *command.QueryRequest) ([]*command.QueryRows, command.ConsistencyLevel, uint64, error)

	// Request processes a request that can both execute and query.
	Request(ctx context.Context, rr *command.ExecuteQueryRequest) ([]*command.ExecuteQueryResponse, uint64, uint64, error)

	// Backup writes a backup of the database to the writer.
	Backup(ctx context.Context, br *command.BackupRequest, dst io.Writer) (int, error)

	// Load an entire SQLite file into the database
	Load(ctx context.Context, lr *command.LoadRequest) error
}

// Manager is the interface node-management systems must implement
type Manager interface {
	// LeaderAddr returns the Raft address of the leader of the cluster.
	LeaderAddr() (string, error)

	// CommitIndex returns the Raft commit index of the cluster.
	CommitIndex() (uint64, error)

	// Remove removes the node, given by id, from the cluster
	Remove(ctx context.Context, rn *command.RemoveNodeRequest) error

	// Demote demotes the voting node, given by id, to a non-voter.
	Demote(ctx context.Context, dn *command.DemoteNodeRequest) error

	// Promote promotes the non-voting node, given by id, to a voter.
	Promote(ctx context.Context, pn *command.PromoteNodeRequest) error

	// Notify notifies this node that a remote node is ready
	// for bootstrapping.
	Notify(n *command.NotifyRequest) error

	// Join joins a remote node to the cluster.
	Join(n *command.JoinRequest) error

	// Stepdown forces this node to relinquish leadership to another node in
	// the cluster. If id is non-empty, leadership will be transferred to the
	// node with the given ID.
	Stepdown(wait bool, id string) error
}

// CredentialStore is the interface credential stores must support.
type CredentialStore interface {
	// AA authenticates and checks authorization for the given perm.
	AA(username, password, perm string) bool
}

// Service provides information about the node and cluster.
type Service struct {
	ln   net.Listener // Incoming connections to the service
	addr net.Addr     // Address on which this service is listening

	db  Database // The queryable system.
	mgr Manager  // The cluster management system.

	credentialStore CredentialStore

	mu             sync.RWMutex
	https          bool              // Serving HTTPS?
	apiAddr        string            // host:port this node serves the HTTP API.
	version        string            // Version of software this node is running.
	maxRequestSize int               // Maximum internode request size.
	open           *rsync.AtomicBool // Tracks whether the service is currently open.

	// connTimeout is the maximum time to wait for data on a
	// connection. Must be set before Open is called.
	connTimeout time.Duration

	// connLimit is the maximum number of concurrent service connections.
	connLimit int

	// connLimiterCh limits the number of in-service connections.
	connLimiterCh chan struct{}

	// connReleased, if set, is called each time a connection gives back its
	// place in the limiter. Tests use it to wait for that moment.
	connReleased func()

	hwmMu      sync.RWMutex
	hwmUpdateC chan<- uint64 // Channel for HWM updates

	logger *log.Logger
}

// New returns a new instance of the cluster service
func New(ln net.Listener, db Database, m Manager, credentialStore CredentialStore) *Service {
	return &Service{
		ln:              ln,
		addr:            ln.Addr(),
		db:              db,
		mgr:             m,
		logger:          log.New(os.Stderr, "[cluster] ", log.LstdFlags),
		credentialStore: credentialStore,
		connTimeout:     connReadTimeout,
		connLimit:       maxConcurrentConns,
		maxRequestSize:  DefaultMaxRequestSize,
		open:            rsync.NewAtomicBool(),
	}
}

// Open opens the Service.
func (s *Service) Open() error {
	if s.open.Is() {
		return ErrServiceOpen
	}

	s.connLimiterCh = make(chan struct{}, s.connLimit)
	s.open.Set()

	go s.serve()
	s.logger.Println("service listening on", s.addr)
	return nil
}

// Close closes the service.
func (s *Service) Close() error {
	err := s.ln.Close()
	if err == nil {
		s.open.Unset()
	}
	return err
}

// RegisterHWMUpdate registers a channel to receive highwater mark update requests.
func (s *Service) RegisterHWMUpdate(c chan<- uint64) {
	s.hwmMu.Lock()
	defer s.hwmMu.Unlock()
	s.hwmUpdateC = c
}

// Addr returns the address the service is listening on.
func (s *Service) Addr() string {
	return s.addr.String()
}

// EnableHTTPS tells the cluster service the API serves HTTPS.
func (s *Service) EnableHTTPS(b bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.https = b
}

// SetMaxRequestSize sets the maximum internode request size. If set to
// less than 1 then no max request size is enforced.
func (s *Service) SetMaxRequestSize(sz int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxRequestSize = sz
}

// SetAPIAddr sets the API address the cluster service returns.
func (s *Service) SetAPIAddr(addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apiAddr = addr
}

// GetAPIAddr returns the previously-set API address
func (s *Service) GetAPIAddr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.apiAddr
}

// SetVersion sets the version of the software this node is running.
func (s *Service) SetVersion(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version = v
}

// GetVersion returns the version of the software this node is running.
func (s *Service) GetVersion() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// GetNodeAPIURL returns fully-specified HTTP(S) API URL for the
// node running this service.
func (s *Service) GetNodeAPIURL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	scheme := "http"
	if s.https {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s", scheme, s.apiAddr)
}

// Stats returns status of the Service.
func (s *Service) Stats() (map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := map[string]any{
		"addr":     s.addr.String(),
		"https":    strconv.FormatBool(s.https),
		"api_addr": s.apiAddr,
	}

	return st, nil
}

// SetConnectionLimit sets the maximum number of concurrent service connections.
// It must be called before Open. Non-positive values use the default limit.
func (s *Service) SetConnectionLimit(n int) error {
	if s.open.Is() {
		return ErrServiceOpen
	}

	if n <= 0 {
		n = maxConcurrentConns
	}

	s.connLimit = n
	return nil
}

func (s *Service) serve() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return err
		}

		select {
		case s.connLimiterCh <- struct{}{}:
			go func() {
				defer func() {
					<-s.connLimiterCh
					if s.connReleased != nil {
						s.connReleased()
					}
				}()
				s.handleConn(conn)
			}()
		default:
			_ = conn.Close()
			numConnRejected.Add(1)
		}
	}
}

func (s *Service) checkCommandPerm(c *proto.Command, perm string) bool {
	if s.credentialStore == nil {
		return true
	}
	return s.credentialStore.AA(c.Credentials.GetUsername(), c.Credentials.GetPassword(), perm)
}

func (s *Service) checkCommandPermAll(c *proto.Command, perms ...string) bool {
	if s.credentialStore == nil {
		return true
	}

	for _, perm := range perms {
		if !s.credentialStore.AA(c.Credentials.GetUsername(), c.Credentials.GetPassword(), perm) {
			return false
		}
	}
	return true
}

const (
	// unauthorizedError is the error returned to a client whose credentials
	// do not grant the permission its command requires.
	unauthorizedError = "unauthorized"

	// unsupportedError is the error returned to a client whose command is
	// one this node no longer acts on.
	unsupportedError = "unsupported"
)

// notSupported lists the command types a node no longer acts on. Such a
// command is answered with "unsupported", whatever credentials it carries,
// and its connection is closed.
var notSupported = map[proto.Command_Type]bool{
	proto.Command_COMMAND_TYPE_LOAD_CHUNK: true,
}

// authorized reports whether the credentials carried by the command grant
// the permission its type requires. A command type not listed here is never
// authorized, so a new type must be added explicitly before a node will act
// on it.
func (s *Service) authorized(c *proto.Command) bool {
	switch c.Type {
	case proto.Command_COMMAND_TYPE_GET_NODE_META:
		return true
	case proto.Command_COMMAND_TYPE_EXECUTE:
		return s.checkCommandPerm(c, auth.PermExecute)
	case proto.Command_COMMAND_TYPE_QUERY:
		return s.checkCommandPerm(c, auth.PermQuery)
	case proto.Command_COMMAND_TYPE_REQUEST:
		return s.checkCommandPermAll(c, auth.PermQuery, auth.PermExecute)
	case proto.Command_COMMAND_TYPE_BACKUP,
		proto.Command_COMMAND_TYPE_BACKUP_STREAM:
		return s.checkCommandPerm(c, auth.PermBackup)
	case proto.Command_COMMAND_TYPE_LOAD:
		return s.checkCommandPerm(c, auth.PermLoad)
	case proto.Command_COMMAND_TYPE_REMOVE_NODE:
		return s.checkCommandPerm(c, auth.PermRemove)
	case proto.Command_COMMAND_TYPE_DEMOTE_NODE:
		return s.checkCommandPerm(c, auth.PermDemote)
	case proto.Command_COMMAND_TYPE_PROMOTE_NODE:
		return s.checkCommandPerm(c, auth.PermPromote)
	case proto.Command_COMMAND_TYPE_NOTIFY:
		return s.checkCommandPerm(c, auth.PermJoin)
	case proto.Command_COMMAND_TYPE_JOIN:
		if jr := c.GetJoinRequest(); jr != nil && !jr.Voter {
			return s.checkCommandPerm(c, auth.PermJoinReadOnly) ||
				s.checkCommandPerm(c, auth.PermJoinReadReplica)
		}
		return s.checkCommandPerm(c, auth.PermJoin)
	case proto.Command_COMMAND_TYPE_STEPDOWN:
		return s.checkCommandPerm(c, auth.PermLeaderOps)
	case proto.Command_COMMAND_TYPE_HIGHWATER_MARK_UPDATE:
		return s.checkCommandPerm(c, auth.PermCDCHWMUpdate)
	default:
		return false
	}
}

// errorResponse returns the encoded response telling a client that its
// command of the given type was rejected, and why. The encoding matches
// what the client expects for that command type.
func errorResponse(t proto.Command_Type, errStr string, close bool) ([]byte, error) {
	var m pb.Message
	switch t {
	case proto.Command_COMMAND_TYPE_EXECUTE:
		m = &proto.CommandExecuteResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_QUERY:
		m = &proto.CommandQueryResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_REQUEST:
		m = &proto.CommandRequestResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_BACKUP,
		proto.Command_COMMAND_TYPE_BACKUP_STREAM:
		m = &proto.CommandBackupResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_LOAD:
		m = &proto.CommandLoadResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_LOAD_CHUNK:
		m = &proto.CommandLoadChunkResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_REMOVE_NODE:
		m = &proto.CommandRemoveNodeResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_DEMOTE_NODE:
		m = &proto.CommandDemoteNodeResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_PROMOTE_NODE:
		m = &proto.CommandPromoteNodeResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_NOTIFY:
		m = &proto.CommandNotifyResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_JOIN:
		m = &proto.CommandJoinResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_STEPDOWN:
		m = &proto.CommandStepdownResponse{Error: errStr, CloseConnection: close}
	case proto.Command_COMMAND_TYPE_HIGHWATER_MARK_UPDATE:
		m = &proto.HighwaterMarkUpdateResponse{Error: errStr, CloseConnection: close}
	default:
		return nil, fmt.Errorf("no response type for command %s", t)
	}
	p, err := pb.Marshal(m)
	if err != nil {
		return nil, err
	}
	if t == proto.Command_COMMAND_TYPE_BACKUP {
		// Non-streaming backup responses are always compressed on the wire.
		return gzCompress(p)
	}
	return p, nil
}

func (s *Service) handleConn(conn net.Conn) {
	defer conn.Close()

	b := make([]byte, protoBufferLengthSize)
	for {
		if s.connTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(s.connTimeout)); err != nil {
				return
			}
		}
		_, err := io.ReadFull(conn, b)
		if err != nil {
			return
		}
		sz := binary.LittleEndian.Uint64(b[0:])
		if s.maxRequestSize > 0 && sz > uint64(s.maxRequestSize) {
			numRequestTooLarge.Add(1)
			conn.Close()
			return
		}

		if s.connTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(s.connTimeout)); err != nil {
				conn.Close()
				return
			}
		}
		p, err := io.ReadAll(io.LimitReader(conn, int64(sz)))
		if err != nil {
			conn.Close()
			numConnShortRead.Add(1)
			return
		}

		c := &proto.Command{}
		err = pb.Unmarshal(p, c)
		if err != nil {
			conn.Close()
			return
		}

		// A command this node no longer acts on is told so and, like any
		// other rejected command, is the last one on its connection.
		if notSupported[c.Type] {
			if p, err := errorResponse(c.Type, unsupportedError, true); err == nil {
				_ = writeBytesWithLength(conn, p)
			}
			return
		}

		// Authorization is decided once, here, before any command is acted
		// on. A rejected command is told so and is then the last command on
		// its connection: returning closes the connection, so no handler
		// below can act on the command by mistake.
		if !s.authorized(c) {
			numUnauthorizedRequest.Add(1)
			if p, err := errorResponse(c.Type, unauthorizedError, true); err == nil {
				_ = writeBytesWithLength(conn, p)
			}
			return
		}

		switch c.Type {
		case proto.Command_COMMAND_TYPE_GET_NODE_META:
			numGetNodeAPIRequest.Add(1)
			ci, err := s.mgr.CommitIndex()
			if err != nil {
				conn.Close()
				return
			}
			p, err = pb.Marshal(&proto.NodeMeta{
				Url:         s.GetNodeAPIURL(),
				CommitIndex: ci,
				Version:     s.GetVersion(),
			})
			if err != nil {
				conn.Close()
				return
			}
			if err := writeBytesWithLength(conn, p); err != nil {
				return
			}
			numGetNodeAPIResponse.Add(1)

		case proto.Command_COMMAND_TYPE_EXECUTE:
			numExecuteRequest.Add(1)
			resp := &proto.CommandExecuteResponse{}

			er := c.GetExecuteRequest()
			if er == nil {
				resp.Error = "ExecuteRequest is nil"
			} else {
				res, idx, err := s.db.Execute(context.Background(), er)
				if err != nil {
					resp.Error = err.Error()
				} else {
					resp.Response = slices.Clone(res)
					resp.RaftIndex = idx
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_QUERY:
			numQueryRequest.Add(1)
			resp := &proto.CommandQueryResponse{}

			qr := c.GetQueryRequest()
			if qr == nil {
				resp.Error = "QueryRequest is nil"
			} else {
				res, _, idx, err := s.db.Query(context.Background(), qr)
				if err != nil {
					resp.Error = err.Error()
				} else {
					resp.Rows = slices.Clone(res)
					resp.RaftIndex = idx
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_REQUEST:
			numRequestRequest.Add(1)
			resp := &proto.CommandRequestResponse{}

			rr := c.GetExecuteQueryRequest()
			if rr == nil {
				resp.Error = "RequestRequest is nil"
			} else {
				res, numRW, idx, err := s.db.Request(context.Background(), rr)
				if err != nil {
					resp.Error = err.Error()
				} else {
					resp.Response = slices.Clone(res)
					resp.NumRW = numRW
					resp.RaftIndex = idx
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_BACKUP:
			numBackupRequest.Add(1)
			resp := &proto.CommandBackupResponse{}

			br := c.GetBackupRequest()
			if br == nil {
				resp.Error = "BackupRequest is nil"
			} else {
				buf := new(bytes.Buffer)
				if _, err := s.db.Backup(context.Background(), br, buf); err != nil {
					resp.Error = err.Error()
				} else {
					resp.Data = buf.Bytes()
				}
			}
			p, err = pb.Marshal(resp)
			if err != nil {
				conn.Close()
				return
			}

			// Compress the backup for less space on the wire between nodes.
			p, err = gzCompress(p)
			if err != nil {
				conn.Close()
				return
			}
			if err := writeBytesWithLength(conn, p); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_BACKUP_STREAM:
			numBackupRequest.Add(1)

			br := c.GetBackupRequest()
			if br == nil {
				// Nothing to stream. Tell the client and end the connection.
				resp := &proto.CommandBackupResponse{Error: "BackupRequest is nil"}
				marshalAndWrite(conn, resp)
				return
			}

			// Older clients expect only a gzip stream and may reuse the connection.
			resp := &proto.CommandBackupResponse{
				Crc32CTrailer:   c.SupportsCrc32CTrailer,
				CloseConnection: c.SupportsCrc32CTrailer,
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}
			var dst io.Writer = conn
			var crcW *rsum.CRC32Writer
			if resp.Crc32CTrailer {
				crcW = rsum.NewCRC32Writer(conn)
				dst = crcW
			}
			br.Compress = true
			if _, err := s.db.Backup(context.Background(), br, dst); err != nil {
				s.logger.Printf("failed to stream backup: %s", err.Error())
				return
			}
			// Even a failed backup can produce valid gzip. Only write the
			// trailer after Backup succeeds, then close to delimit the stream.
			if crcW != nil {
				if err := binary.Write(conn, binary.LittleEndian, crcW.Sum32()); err != nil {
					s.logger.Printf("failed to write backup trailer: %s", err)
				}
				return
			}

		case proto.Command_COMMAND_TYPE_LOAD:
			numLoadRequest.Add(1)
			resp := &proto.CommandLoadResponse{}

			lr := c.GetLoadRequest()
			if lr == nil {
				resp.Error = "LoadRequest is nil"
			} else {
				if err := s.db.Load(context.Background(), lr); err != nil {
					resp.Error = fmt.Sprintf("remote node failed to load: %s", err.Error())
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				conn.Close()
				return
			}

		case proto.Command_COMMAND_TYPE_REMOVE_NODE:
			numRemoveNodeRequest.Add(1)
			resp := &proto.CommandRemoveNodeResponse{}

			rn := c.GetRemoveNodeRequest()
			if rn == nil {
				resp.Error = "RemoveNodeRequest is nil"
			} else {
				if err := s.mgr.Remove(context.Background(), rn); err != nil {
					resp.Error = err.Error()
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_DEMOTE_NODE:
			numDemoteNodeRequest.Add(1)
			resp := &proto.CommandDemoteNodeResponse{}

			dn := c.GetDemoteNodeRequest()
			if dn == nil {
				resp.Error = "DemoteNodeRequest is nil"
			} else {
				if err := s.mgr.Demote(context.Background(), dn); err != nil {
					resp.Error = err.Error()
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_PROMOTE_NODE:
			numPromoteNodeRequest.Add(1)
			resp := &proto.CommandPromoteNodeResponse{}

			pn := c.GetPromoteNodeRequest()
			if pn == nil {
				resp.Error = "PromoteNodeRequest is nil"
			} else {
				if err := s.mgr.Promote(context.Background(), pn); err != nil {
					resp.Error = err.Error()
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_NOTIFY:
			numNotifyRequest.Add(1)
			resp := &proto.CommandNotifyResponse{}

			nr := c.GetNotifyRequest()
			if nr == nil {
				resp.Error = "NotifyRequest is nil"
			} else {
				if err := s.mgr.Notify(nr); err != nil {
					resp.Error = err.Error()
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_JOIN:
			numJoinRequest.Add(1)
			resp := &proto.CommandJoinResponse{}

			jr := c.GetJoinRequest()
			if jr == nil {
				resp.Error = "JoinRequest is nil"
			} else if err := s.mgr.Join(jr); err != nil {
				resp.Error = err.Error()
				if err.Error() == "not leader" {
					laddr, err := s.mgr.LeaderAddr()
					if err != nil {
						resp.Error = err.Error()
					} else {
						resp.Leader = laddr
					}
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_STEPDOWN:
			numStepdownRequest.Add(1)
			resp := &proto.CommandStepdownResponse{}

			sr := c.GetStepdownRequest()
			if sr == nil {
				resp.Error = "StepdownRequest is nil"
			} else {
				if err := s.mgr.Stepdown(sr.Wait, sr.Id); err != nil {
					resp.Error = err.Error()
				}
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}

		case proto.Command_COMMAND_TYPE_HIGHWATER_MARK_UPDATE:
			numBroadcastHWMRequest.Add(1)
			resp := &proto.HighwaterMarkUpdateResponse{}

			br := c.GetHighwaterMarkUpdateRequest()
			if br == nil {
				resp.Error = "HighwaterMarkUpdateRequest is nil"
			} else {
				// Send to registered channel if available
				s.hwmMu.RLock()
				if s.hwmUpdateC != nil {
					select {
					case s.hwmUpdateC <- br.HighwaterMark:
					default:
						// Channel is full, don't block
						numHWMUpdateDropped.Add(1)
					}
				}
				s.hwmMu.RUnlock()
			}
			if err := marshalAndWrite(conn, resp); err != nil {
				return
			}
		}
	}
}

func marshalAndWrite(conn net.Conn, m pb.Message) error {
	p, err := pb.Marshal(m)
	if err != nil {
		conn.Close()
		return err
	}
	return writeBytesWithLength(conn, p)
}

func writeBytesWithLength(conn net.Conn, p []byte) error {
	b := make([]byte, protoBufferLengthSize)
	binary.LittleEndian.PutUint64(b[0:], uint64(len(p)))
	_, err := conn.Write(b)
	if err != nil {
		return err
	}
	_, err = conn.Write(p)
	return err
}

// gzCompress compresses the given byte slice.
func gzCompress(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	gzw, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		return nil, fmt.Errorf("gzip new writer: %s", err)
	}

	if _, err := gzw.Write(b); err != nil {
		return nil, fmt.Errorf("gzip Write: %s", err)
	}
	if err := gzw.Close(); err != nil {
		return nil, fmt.Errorf("gzip Close: %s", err)
	}
	return buf.Bytes(), nil
}
