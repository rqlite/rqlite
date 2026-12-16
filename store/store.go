// Package store provides a distributed SQLite instance.
//
// Distributed consensus is provided via the Raft algorithm.
package store

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"expvar"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/rqlite/rqlite/v10/command"
	"github.com/rqlite/rqlite/v10/command/chunking"
	"github.com/rqlite/rqlite/v10/command/proto"
	sql "github.com/rqlite/rqlite/v10/db"
	"github.com/rqlite/rqlite/v10/db/humanize"
	"github.com/rqlite/rqlite/v10/internal/expvarutil"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/progress"
	"github.com/rqlite/rqlite/v10/internal/random"
	"github.com/rqlite/rqlite/v10/internal/rsum"
	"github.com/rqlite/rqlite/v10/internal/rsync"
	"github.com/rqlite/rqlite/v10/monitor"
	"github.com/rqlite/rqlite/v10/snapshot"
	rlog "github.com/rqlite/rqlite/v10/store/log"
	"github.com/rqlite/rqlite/v10/store/throttler"
)

var (
	// ErrNotOpen is returned when a Store is not open.
	ErrNotOpen = errors.New("store not open")

	// ErrOpen is returned when a Store is already open.
	ErrOpen = errors.New("store already open")

	// ErrNotReady is returned when a Store is not ready to accept requests.
	ErrNotReady = errors.New("store not ready")

	// ErrNotLeader is returned when a node attempts to execute a leader-only
	// operation.
	ErrNotLeader = errors.New("not leader")

	// ErrJoinSuffrageMismatch is returned when a join request would replace
	// an existing node of a different type, such as a non-voter replacing
	// a voter.
	ErrJoinSuffrageMismatch = errors.New("join would replace node of different suffrage")

	// ErrJoinReplacesMultiple is returned when a join request would replace
	// more than one existing node.
	ErrJoinReplacesMultiple = errors.New("join would replace more than one node")

	// ErrLeaderNotFound is returned when a node cannot locate a leader.
	ErrLeaderNotFound = errors.New("leader not found")

	// ErrNotSingleNode is returned when a node attempts to execute a single-node
	// only operation.
	ErrNotSingleNode = errors.New("not single-node")

	// ErrStaleRead is returned if executing the query would violate the
	// requested freshness.
	ErrStaleRead = errors.New("stale read")

	// ErrStrongReadNeeded is returned if a strong read is required to
	// guarantee linearizability.
	ErrStrongReadNeeded = errors.New("strong read required")

	// ErrOpenTimeout is returned when the Store does not apply its initial
	// logs within the specified time.
	ErrOpenTimeout = errors.New("timeout waiting for initial logs application")

	// ErrWaitForRemovalTimeout is returned when the Store does not confirm removal
	// of a node within the specified time.
	ErrWaitForRemovalTimeout = errors.New("timeout waiting for node removal confirmation")

	// ErrWaitForLeaderTimeout is returned when the Store cannot determine the leader
	// within the specified time.
	ErrWaitForLeaderTimeout = errors.New("timeout waiting for leader")

	// ErrWaitForFSMTimeout is returned when the FSM does not apply a given commit
	// index within the specified time.
	ErrWaitForFSMTimeout = errors.New("timeout waiting for fsm")

	// ErrInvalidBackupFormat is returned when the requested backup format
	// is not valid.
	ErrInvalidBackupFormat = errors.New("invalid backup format")

	// ErrBackupCASFailed is returned when we cannot acquire the backup CAS lock.
	ErrBackupCASFailed = errors.New("failed to acquire backup CAS lock")

	// ErrInvalidVacuum is returned when the requested backup format is not
	// compatible with vacuum.
	ErrInvalidVacuum = errors.New("invalid vacuum")

	// ErrInvalidAnalyzeLimit is returned when SQLite cannot use the requested analysis limit.
	ErrInvalidAnalyzeLimit = errors.New("invalid analysis limit")

	// ErrLoadInProgress is returned when a load is already in progress and the
	// requested operation cannot be performed.
	ErrLoadInProgress = errors.New("load in progress")

	// ErrNothingNewToSnapshot is returned when a snapshot is requested but there
	// are no new log entries to snapshot.
	ErrNothingNewToSnapshot = errors.New("nothing new to snapshot")

	// ErrNodeNotFound is returned when a node with a given ID is not found in the cluster.
	ErrNodeNotFound = errors.New("node not found in cluster")

	// ErrClusterNotFound is returned when a cluster should exist but does not.
	ErrClusterNotFound = errors.New("cluster not found")

	// ErrNoWALToSnapshot is returned when a snapshot is requested but there is no
	// WAL data to snapshot. This can happen when the Raft log contains only entries
	// that don't modify the database (e.g. cluster membership changes).
	ErrNoWALToSnapshot = errors.New("no WAL data available for snapshot")
)

// DefaultAnalyzeLimit is the approximate number of entries to analyze per index.
const DefaultAnalyzeLimit = 1000

const (
	cdcChanLen             = 100 // Size of the channel on which CDC events are sent.
	cleanSnapshotName      = "clean_snapshot"
	snapshotsDirName       = "wsnapshots"
	walStagingDirName      = "wal-staging"
	restoreScratchPattern  = "rqlite-restore-*"
	bootScratchPattern     = "rqlite-boot-*"
	backupScratchPattern   = "rqlite-backup-*"
	raftDBPath             = "raft.db"         // Changing this will break backwards compatibility.
	peersPath              = "raft/peers.json" // The "raft" directory exists only to hold the peers file during cluster recovery.
	peersInfoPath          = "raft/peers.info"
	applyTimeout           = 10 * time.Second
	sqliteFile             = "db.sqlite"
	linearizableTimeout    = 1 * time.Second
	leaderWaitDelay        = 100 * time.Millisecond
	appliedWaitDelay       = 100 * time.Millisecond
	commitEquivalenceDelay = 50 * time.Millisecond
	truncateTimeout        = 250 * time.Millisecond
	backupCASTimeout       = 10 * time.Second
	backupCASRetryDelay    = 100 * time.Millisecond
	connectionPoolCount    = 5
	connectionTimeout      = 10 * time.Second
	raftLogCacheSize       = 512
	trailingScale          = 1.25
	observerChanLen        = 50

	baseVacuumTimeKey = "rqlite_base_vacuum"
	lastVacuumTimeKey = "rqlite_last_vacuum"
)

const (
	numSnapshots                = "num_snapshots"
	numSnapshotsFailed          = "num_snapshots_failed"
	numUserSnapshots            = "num_user_snapshots"
	numUserSnapshotsFailed      = "num_user_snapshots_failed"
	numWALSnapshots             = "num_wal_snapshots"
	numWALSnapshotsFailed       = "num_wal_snapshots_failed"
	numSnapshotsFull            = "num_snapshots_full"
	numSnapshotsIncremental     = "num_snapshots_incremental"
	numAutoVacuums              = "num_auto_vacuums"
	numAutoVacuumsFailed        = "num_auto_vacuums_failed"
	autoVacuumDuration          = "auto_vacuum_duration"
	numAutoOptimizes            = "num_auto_optimizes"
	numAutoOptimizesFailed      = "num_auto_optimizes_failed"
	autoOptimizeDuration        = "auto_optimize_duration"
	numBoots                    = "num_boots"
	numBackups                  = "num_backups"
	numLoads                    = "num_loads"
	numRestores                 = "num_restores"
	numRestoresFailed           = "num_restores_failed"
	numRestoresStart            = "num_restores_start"
	numRestoresStartSkipped     = "num_restores_start_skipped"
	numAutoRestores             = "num_auto_restores"
	numAutoRestoresSkipped      = "num_auto_restores_skipped"
	numAutoRestoresFailed       = "num_auto_restores_failed"
	numRecoveries               = "num_recoveries"
	numProviderChecks           = "num_provider_checks"
	numProviderProvides         = "num_provider_provides"
	numProviderProvidesFail     = "num_provider_provides_fail"
	numUncompressedCommands     = "num_uncompressed_commands"
	numCompressedCommands       = "num_compressed_commands"
	numJoins                    = "num_joins"
	numIgnoredJoins             = "num_ignored_joins"
	numRemovedBeforeJoins       = "num_removed_before_joins"
	numRejectedJoins            = "num_rejected_joins"
	numDemotes                  = "num_demotes"
	numIgnoredDemotes           = "num_ignored_demotes"
	numPromotes                 = "num_promotes"
	numIgnoredPromotes          = "num_ignored_promotes"
	numDBStatsErrors            = "num_db_stats_errors"
	numVerifyLeader             = "num_verify_leader"
	numVerifyLeaderFailed       = "num_verify_leader_failed"
	verifyLeaderDuration        = "verify_leader_duration"
	fsmApplyDuration            = "fsm_apply_duration_us"
	snapshotCreateDuration      = "snapshot_create_duration"
	snapshotSyncDuration        = "snapshot_sync_duration"
	numSnapshotPersists         = "num_snapshot_persists"
	numSnapshotPersistsFailed   = "num_snapshot_persists_failed"
	snapshotPersistDuration     = "snapshot_persist_duration"
	snapshotCRC32CreateDuration = "snapshot_crc32_create_duration"
	leaderChangesObserved       = "leader_changes_observed"
	leaderChangesDropped        = "leader_changes_dropped"
	failedHeartbeatObserved     = "failed_heartbeat_observed"
	nodesReapedOK               = "nodes_reaped_ok"
	nodesReapedFailed           = "nodes_reaped_failed"
)

// stats captures stats for the Store.
var stats *expvar.Map

func init() {
	stats = expvar.NewMap("store")
	monitor.RegisterDefinitions("store", MetricDefinitions())
	monitor.RegisterDefinitions("raft", RaftMetricDefinitions())
	ResetStats()
}

func recordDuration(stat string, startT time.Time) {
	stats.Get(stat).(*expvar.Int).Set(time.Since(startT).Milliseconds())
}

// ExpvarStats returns a point-in-time copy of the store expvar metrics.
func ExpvarStats() (map[string]any, error) {
	return expvarutil.Numbers(stats), nil
}

// MetricDefinitions returns the definitions keyed by the field names in ExpvarStats.
func MetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		numSnapshots:                {Type: monitor.Counter, Description: "FSM snapshots successfully created."},
		numSnapshotsFailed:          {Type: monitor.Counter, Description: "FSM snapshot creation attempts recorded as failures."},
		numUserSnapshots:            {Type: monitor.Counter, Description: "Successful application-requested snapshots."},
		numUserSnapshotsFailed:      {Type: monitor.Counter, Description: "Application-requested snapshot operations recorded as failures."},
		numWALSnapshots:             {Type: monitor.Counter, Description: "Successful snapshots triggered by the WAL size threshold."},
		numWALSnapshotsFailed:       {Type: monitor.Counter, Description: "Snapshot attempts triggered by the WAL size threshold that failed."},
		numSnapshotsFull:            {Type: monitor.Counter, Description: "Full FSM snapshots created."},
		numSnapshotsIncremental:     {Type: monitor.Counter, Description: "Incremental FSM snapshots created."},
		numAutoVacuums:              {Type: monitor.Counter, Description: "Successful automatic database vacuums."},
		numAutoVacuumsFailed:        {Type: monitor.Counter, Description: "Automatic database vacuums that failed."},
		autoVacuumDuration:          {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recently timed automatic SQLite vacuum."},
		numAutoOptimizes:            {Type: monitor.Counter, Description: "Successful automatic database optimizations."},
		numAutoOptimizesFailed:      {Type: monitor.Counter, Description: "Automatic database optimizations that failed."},
		autoOptimizeDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recently timed automatic SQLite optimization."},
		numBoots:                    {Type: monitor.Counter, Description: "Successful loads of a database through the store boot operation."},
		numBackups:                  {Type: monitor.Counter, Description: "Successful store backup operations."},
		numLoads:                    {Type: monitor.Counter, Description: "Successful store load operations."},
		numRestores:                 {Type: monitor.Counter, Description: "Successful FSM restores from a Raft snapshot."},
		numRestoresFailed:           {Type: monitor.Counter, Description: "Failed FSM restores from a Raft snapshot."},
		numRestoresStart:            {Type: monitor.Counter, Description: "Startups with snapshots where the local database required a restore."},
		numRestoresStartSkipped:     {Type: monitor.Counter, Description: "Snapshot restores skipped at startup after verifying the local database."},
		numAutoRestores:             {Type: monitor.Counter, Description: "Successful automatic database restores."},
		numAutoRestoresSkipped:      {Type: monitor.Counter, Description: "Automatic database restores skipped by this node."},
		numAutoRestoresFailed:       {Type: monitor.Counter, Description: "Automatic database restores that failed."},
		numRecoveries:               {Type: monitor.Counter, Description: "Store recoveries using a supplied Raft peers configuration."},
		numProviderChecks:           {Type: monitor.Counter, Description: "Backup provider checks of the database's last applied index."},
		numProviderProvides:         {Type: monitor.Counter, Description: "Attempts to supply a database through the backup provider."},
		numProviderProvidesFail:     {Type: monitor.Counter, Description: "Backup provider attempts that returned an error."},
		numUncompressedCommands:     {Type: monitor.Counter, Description: "Raft commands marshaled without compression."},
		numCompressedCommands:       {Type: monitor.Counter, Description: "Raft commands marshaled with compression."},
		numJoins:                    {Type: monitor.Counter, Description: "Successful cluster joins."},
		numIgnoredJoins:             {Type: monitor.Counter, Description: "Join requests ignored because the requested membership already existed."},
		numRemovedBeforeJoins:       {Type: monitor.Counter, Description: "Existing cluster members removed before admitting a join."},
		numRejectedJoins:            {Type: monitor.Counter, Description: "Join requests rejected due to conflicting cluster membership."},
		numDemotes:                  {Type: monitor.Counter, Description: "Successful cluster membership demotions."},
		numIgnoredDemotes:           {Type: monitor.Counter, Description: "Demotion requests ignored because the node was already a nonvoter."},
		numPromotes:                 {Type: monitor.Counter, Description: "Successful cluster membership promotions."},
		numIgnoredPromotes:          {Type: monitor.Counter, Description: "Promotion requests ignored because the node was already a voter."},
		numDBStatsErrors:            {Type: monitor.Counter, Description: "Errors retrieving SQLite diagnostic statistics for the store."},
		numVerifyLeader:             {Type: monitor.Counter, Description: "Successful Raft leadership verifications."},
		numVerifyLeaderFailed:       {Type: monitor.Counter, Description: "Raft leadership verification attempts that failed."},
		verifyLeaderDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful Raft leadership verification."},
		fsmApplyDuration:            {Type: monitor.Gauge, Unit: "us", Description: "Time spent applying the most recent log entry in the rqlite FSM."},
		snapshotCreateDuration:      {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful FSM snapshot creation."},
		snapshotSyncDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Time spent synchronizing before the most recently timed FSM snapshot."},
		numSnapshotPersists:         {Type: monitor.Counter, Description: "FSM snapshots successfully persisted to their sink."},
		numSnapshotPersistsFailed:   {Type: monitor.Counter, Description: "FSM snapshot persistence attempts that failed."},
		snapshotPersistDuration:     {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful FSM snapshot persistence."},
		snapshotCRC32CreateDuration: {Type: monitor.Gauge, Unit: "ms", Description: "Time spent computing the most recently recorded database fingerprint checksum."},
		leaderChangesObserved:       {Type: monitor.Counter, Description: "Leadership notifications delivered to registered local observers."},
		leaderChangesDropped:        {Type: monitor.Counter, Description: "Leadership notifications dropped during delivery to registered local observers."},
		failedHeartbeatObserved:     {Type: monitor.Counter, Description: "Failed peer heartbeat notifications received by this node's Raft observer."},
		nodesReapedOK:               {Type: monitor.Counter, Description: "Unreachable nodes successfully removed from the cluster."},
		nodesReapedFailed:           {Type: monitor.Counter, Description: "Failed attempts to remove an unreachable node from the cluster."},
	}
}

// RaftMetricDefinitions returns the definitions for the local RaftStats fields.
func RaftMetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		"applied_index": {Type: monitor.Gauge, Description: "Last Raft log index sent to the local FSM. SQLite may still be processing it."},
		"commit_index":  {Type: monitor.Gauge, Description: "Highest Raft log index known to be committed on this node."},
		"role":          {Type: monitor.Info, Description: "Local Raft role: Follower, Candidate, Leader, or Shutdown."},
		"term":          {Type: monitor.Gauge, Description: "Current election term as observed by this node."},
	}
}

// ResetStats resets the expvar stats for this module. Mostly for test purposes.
func ResetStats() {
	stats.Init()
	for key := range MetricDefinitions() {
		stats.Add(key, 0)
	}
}

// SnapshotStore is the interface Snapshot stores must implement.
type SnapshotStore interface {
	raft.SnapshotStore

	// DueNext returns the type of snapshot due next.
	DueNext() (snapshot.Type, error)

	// SetDueNext sets the type of snapshot due next.
	SetDueNext(snapshot.Type) error

	// Stats returns stats about the Snapshot Store.
	Stats() (map[string]any, error)

	// Reap reaps old snapshots, returning the number of snapshots reaped
	// and WAL files checkpointed.
	Reap() (int, int, error)

	// Close shuts down background goroutines in the snapshot store.
	Close() error
}

// Checkpointer is the interface systems which can checkpoint databases must implement.
type Checkpointer interface {
	Checkpoint(w io.Writer, timeout time.Duration) (*sql.CheckpointManagerMeta, int64, error)
}

// ClusterState defines the possible Raft states the current node can be in
type ClusterState int

// Represents the Raft cluster states
const (
	Leader ClusterState = iota
	Follower
	Candidate
	Shutdown
	Unknown
)

// Store is a SQLite database, where all changes are made via Raft consensus.
type Store struct {
	open          *rsync.AtomicBool
	raftDir       string
	raftDBPath    string
	snapshotDir   string
	walStagingDir string
	peersPath     string
	peersInfoPath string

	cleanSnapshotPath string
	crcBadHandler     func(fpCRC32, actualCRC32 uint32) // For test purposes.

	restorePath   string
	restoreDoneCh chan struct{}

	raft    *raft.Raft // The consensus mechanism.
	ly      Layer
	raftTn  *NodeTransport
	raftID  string    // Node ID.
	dbConf  *DBConfig // SQLite database config.
	dbPath  string    // Path to underlying SQLite file.
	walPath string    // Path to WAL file.
	dbDir   string    // Path to directory containing SQLite file.

	dbCfg        *sql.Config      // How the SQLite database is opened.
	db           *sql.SwappableDB // The underlying SQLite store.
	checkpointer Checkpointer

	cdcCollator *sql.CDCCollator
	cdcConf     *CDCConfig // nil if CDC is not enabled.
	cdcOutCh    chan *proto.CDCIndexedEventGroup

	dechunkManager *chunking.DechunkerManager
	cmdProc        *CommandProcessor

	// Channels that must be closed for the Store to be considered ready.
	readyChans *rsync.ReadyChannels

	// Channels for WAL-size triggered snapshotting
	snapshotWClose chan struct{}
	snapshotWDone  chan struct{}

	// Channels for periodic auto-optimization.
	autoOptimizeClose chan struct{}
	autoOptimizeDone  chan struct{}

	// Snapshotting synchronization and management
	userSnapshotMu sync.Mutex
	snapshotSync   *rsync.SyncChannels
	snapshotCAS    *rsync.CheckAndSet

	// Latest log entry index actually reflected by the FSM. Due to Raft code
	// these values are not updated automatically after a Snapshot-restore.
	fsmIdx        atomic.Uint64
	fsmTarget     *rsync.ReadyTarget[uint64]
	fsmTerm       atomic.Uint64
	fsmUpdateTime *rsync.AtomicTime // This is node-local time.

	// appendedAtTime is the Leader's clock time when that Leader appended the log entry.
	// The Leader that actually appended the log entry is not necessarily the current Leader.
	appendedAtTime *rsync.AtomicTime

	strongReadTerm atomic.Uint64 // Term of most recent Strong Read

	dbModifiedTime *rsync.AtomicTime // Last time the database file was modified.

	// Latest log entry index which actually changed the database.
	dbAppliedIdx  atomic.Uint64
	appliedTarget *rsync.ReadyTarget[uint64]

	reqMarshaller *command.RequestMarshaler // Request marshaler for writing to log.
	raftLog       raft.LogStore             // Persistent log store.
	raftStable    raft.StableStore          // Persistent k-v store.
	boltStore     *rlog.Log                 // Physical store.
	snapshotStore SnapshotStore             // Snapshot store.

	// Raft changes observer
	leaderObserversMu sync.RWMutex
	leaderObservers   []chan<- bool
	observerClose     chan struct{}
	observerDone      chan struct{}
	observerChan      chan raft.Observation
	observer          *raft.Observer

	firstLogAppliedT time.Time // Time first log is applied
	openT            time.Time // Timestamp when Store opens.

	// Throttler for controlling the rate of incoming requests that modify the database.
	// This is used to avoid overwhelming the system when it's under heavy load. It's
	// preferable to throttle incoming requests when needed rather than just suddenly
	// falling over.
	throttler *throttler.Throttler

	logger *log.Logger

	joinMu          sync.Mutex
	notifyMu        sync.Mutex
	BootstrapExpect int
	bootstrapped    bool
	notifyingNodes  map[string]*Server

	ShutdownOnRemove         bool
	NoSnapshotOnClose        bool
	SnapshotThreshold        uint64
	SnapshotThresholdWALSize uint64
	SnapshotInterval         time.Duration
	SnapshotReapThreshold    int
	LeaderLeaseTimeout       time.Duration
	HeartbeatTimeout         time.Duration
	ElectionTimeout          time.Duration
	CommitTimeout            time.Duration
	ApplyTimeout             time.Duration
	RaftLogLevel             string
	NoFreeListSync           bool
	AutoVacInterval          time.Duration
	AutoOptimizeInterval     time.Duration
	CompressSnapTransport    bool
	MaxReadOnlyConns         int
	NoVerifyDB               bool

	// Node-reaping configuration
	ReapTimeout         time.Duration
	ReapReadOnlyTimeout time.Duration

	numTrailingLogs uint64

	// For whitebox testing
	numLRUpgraded            atomic.Uint64
	numFullSnapshots         int
	numFullSnapshotsMetaFail atomic.Uint64
	numIncSnapshots          atomic.Uint64
	numIncSnapshotsRetryable atomic.Uint64
	numAutoVacuums           int
	numIgnoredJoins          int
	numNoops                 atomic.Uint64
	numSnapshots             atomic.Uint64
	numSnapshotsSkipped      atomic.Uint64
	numSnapshotsStart        atomic.Uint64
}

// New returns a new Store.
func New(c *Config, ly Layer) *Store {
	logger := c.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[store] ", log.LstdFlags)
	}

	dbPath := filepath.Join(c.Dir, sqliteFile)
	return &Store{
		open:              rsync.NewAtomicBool(),
		ly:                ly,
		raftDir:           c.Dir,
		raftDBPath:        filepath.Join(c.Dir, raftDBPath),
		snapshotDir:       filepath.Join(c.Dir, snapshotsDirName),
		walStagingDir:     filepath.Join(c.Dir, walStagingDirName),
		peersPath:         filepath.Join(c.Dir, peersPath),
		peersInfoPath:     filepath.Join(c.Dir, peersInfoPath),
		cleanSnapshotPath: filepath.Join(c.Dir, cleanSnapshotName),
		restoreDoneCh:     make(chan struct{}),
		raftID:            c.ID,
		dbConf:            c.DBConf,
		dbPath:            dbPath,
		walPath:           sql.WALPath(dbPath),
		dbDir:             filepath.Dir(dbPath),
		cdcConf:           c.CDC,
		cdcOutCh:          make(chan *proto.CDCIndexedEventGroup, cdcChanLen),
		readyChans:        rsync.NewReadyChannels(),
		leaderObservers:   make([]chan<- bool, 0),
		reqMarshaller:     command.NewRequestMarshaler(),
		throttler:         throttler.DefaultThrottler(),
		logger:            logger,
		notifyingNodes:    make(map[string]*Server),
		ApplyTimeout:      applyTimeout,
		snapshotSync:      rsync.NewSyncChannels(),
		snapshotCAS:       rsync.NewCheckAndSet(),
		fsmTarget:         rsync.NewReadyTarget[uint64](),
		fsmUpdateTime:     rsync.NewAtomicTime(),
		appendedAtTime:    rsync.NewAtomicTime(),
		dbModifiedTime:    rsync.NewAtomicTime(),
		appliedTarget:     rsync.NewReadyTarget[uint64](),
	}
}

// SetRestorePath sets the path to a file containing a copy of a
// SQLite database. This database will be loaded if and when the
// node becomes the Leader for the first time only. The Store will
// also delete the file when it's finished with it.
//
// This function should only be called before the Store is opened
// and setting the restore path means the Store will not report
// itself as ready until a restore has been attempted.
func (s *Store) SetRestorePath(path string) error {
	if s.open.Is() {
		return ErrOpen
	}

	if !sql.IsValidSQLiteFile(path) {
		return fmt.Errorf("file %s is not a valid SQLite file", path)
	}

	s.RegisterReadyChannel(s.restoreDoneCh)
	s.restorePath = path
	return nil
}

// Open opens the Store.
func (s *Store) Open() (retErr error) {
	defer func() {
		if retErr == nil {
			s.open.Set()
		}
	}()

	if s.open.Is() {
		return ErrOpen
	}

	s.fsmIdx.Store(0)
	s.fsmTarget.Reset()
	s.fsmTerm.Store(0)
	s.fsmUpdateTime.Store(time.Time{})
	s.appendedAtTime.Store(time.Time{})
	s.strongReadTerm.Store(0)
	s.dbAppliedIdx.Store(0)
	s.appliedTarget.Reset()
	s.numLRUpgraded.Store(0)
	s.numNoops.Store(0)
	s.numSnapshots.Store(0)
	s.openT = time.Now()
	s.logger.Printf("opening store with node ID %s, listening on %s", s.raftID, s.ly.Addr().String())

	// Clean up a never-used file from previous releases.
	fsutil.Remove(filepath.Join(s.raftDir, "applied_index"))

	// Create the data directory, and the directory in which an operator places
	// the peers file when recovering a cluster.
	s.logger.Printf("ensuring data directory exists at %s", s.raftDir)
	if err := os.MkdirAll(s.raftDir, 0755); err != nil {
		return err
	}
	peersDir := filepath.Dir(s.peersPath)
	if err := os.MkdirAll(peersDir, 0755); err != nil {
		return err
	}
	if err := writeRecoveryREADME(peersDir); err != nil {
		s.logger.Printf("failed to write README to %s: %s", peersDir, err.Error())
	}
	decMgmr, err := chunking.NewDechunkerManager(filepath.Dir(s.dbPath))
	if err != nil {
		return err
	}
	s.dechunkManager = decMgmr
	s.cmdProc = NewCommandProcessor(s.logger, s.dechunkManager)

	// Create the database directory, if it doesn't already exist.
	parentDBDir := filepath.Dir(s.dbPath)
	if !fsutil.DirExists(parentDBDir) {
		s.logger.Printf("creating directory for database at %s", parentDBDir)
		err := os.MkdirAll(parentDBDir, 0755)
		if err != nil {
			return err
		}
	}

	// Create Raft-compatible network layer.
	nt := raft.NewNetworkTransport(NewTransport(s.ly), connectionPoolCount, connectionTimeout, nil)
	s.raftTn = NewNodeTransport(nt, s.CompressSnapTransport)

	// Don't allow control over trailing logs directly, just implement a policy.
	// With no snapshot threshold set, Raft runs with its own default, and that
	// is the value Snapshot() must restore afterwards.
	s.numTrailingLogs = uint64(float64(s.SnapshotThreshold) * trailingScale)
	if s.SnapshotThreshold == 0 {
		s.numTrailingLogs = raft.DefaultConfig().TrailingLogs
	}

	raftConfig := s.raftConfig()

	// Upgrade any preexisting snapshots.
	old7SnapshotDir := filepath.Join(s.raftDir, "snapshots")
	old8SnapshotDir := filepath.Join(s.raftDir, "rsnapshots")
	if err := snapshot.Upgrade7To8(old7SnapshotDir, old8SnapshotDir, s.logger); err != nil {
		return fmt.Errorf("failed to upgrade v7 snapshots: %s", err)
	}
	if err := snapshot.Upgrade8To10(old8SnapshotDir, s.snapshotDir, s.logger); err != nil {
		return fmt.Errorf("failed to upgrade v8 snapshots: %s", err)
	}

	// Create store for the Snapshots.
	snapshotStore, err := snapshot.NewStore(s.snapshotDir)
	if err != nil {
		return fmt.Errorf("failed to create snapshot store: %s", err)
	}
	snapshotStore.SetNoVerifyDB(s.NoVerifyDB)
	snapshotStore.LogReaping = s.hcLogLevel() < hclog.Warn
	if s.SnapshotReapThreshold > 0 {
		snapshotStore.SetReapThreshold(s.SnapshotReapThreshold)
	}
	s.snapshotStore = snapshotStore
	snaps, err := s.snapshotStore.List()
	if err != nil {
		return fmt.Errorf("list snapshots: %s", err)
	}
	s.logger.Printf("%d preexisting snapshots present", len(snaps))

	// Are we about to recover a node from a static config?
	recoveringNode := fsutil.PathExists(s.peersPath)

	// Now, check if the most recent snapshot operation ran to completion
	// without error and also check if the underlying DB file is unchanged since
	// that snapshot. It shouldn't be changed -- that would require manual
	// intervention which would potentially break rqlite -- but protect against
	// it anyway. This could also happen in certain downgrade-then-upgrade-again
	// scenarios. Anyway if it all looks good we can skip restoring the SQLite
	// database from the Raft snapshot store because the contents are logically
	// the same.

	removeDBFiles := true
	if err := func() error {
		if snapshotStore.Len() == 0 {
			return nil
		}

		defer func() {
			if removeDBFiles {
				stats.Add(numRestoresStart, 1)
				s.numSnapshotsStart.Add(1)
				if err := s.discardSnapshotBaseline(); err != nil {
					s.logger.Printf("warning: %s", err)
				}
			}
		}()

		if recoveringNode {
			s.logger.Printf("node recovery requested so full restore needed, ignoring snapshots")
			return nil
		}
		if !fsutil.PathExists(s.cleanSnapshotPath) {
			return nil
		}
		fp := &FileFingerprint{}
		if err := fp.ReadFromFile(s.cleanSnapshotPath); err != nil {
			s.logger.Printf("failed to read clean snapshot (%s), performing full restore", err)
			return nil
		}
		mt, sz, err := fsutil.ModTimeSize(s.dbPath)
		if err != nil {
			s.logger.Printf("failed to read mod time and size of database file (%s), performing full restore", err)
			return nil
		}

		li, tm, err := snapshotStore.LatestIndexTerm()
		if err != nil {
			s.logger.Printf("failed to retrieve latest snapshot index/term (%s), performing full restore", err)
			return nil
		}

		// The SQLite file must be unchanged since it was fingerprinted, and must be the
		// file which corresponds to the newest snapshot in the Snapshot Store. If the
		// Store has moved on without the SQLite file moving with it, then a snapshot
		// reached the Store but was never restored into the FSM, and taking the fast
		// path would mean coming up at an index this database has never seen.
		if fp.Index == 0 && fp.Term == 0 {
			s.logger.Printf("clean snapshot predates recording of snapshot index and term, full restore needed")
			return nil
		}
		if !fp.ValidFor(mt, sz, li, tm) {
			s.logger.Printf("clean snapshot check failed, full restore needed (%s, database file mod time: %s, size: %d, newest snapshot index: %d, term: %d)",
				fp, mt, sz, li, tm)
			return nil
		}

		// The SQLite file is probably OK, so let's proceed. However we need to
		// verify its checksum matches what we recorded at snapshot time. This is done
		// asynchronously so as not to block startup. Writes will go into the WAL in
		// the meantime. We must also block snapshotting until this check is complete
		// so the main SQLite file is not touched during the CRC32 calculation. If
		// the checksum fails to match, we log and exit, as this indicates a serious
		// data integrity issue. If we're running in a cluster, the cluster should
		// provide the fault tolerance.
		if err := s.snapshotCAS.Begin("check-clean-snapshot"); err != nil {
			return err
		}
		go func() {
			cleanupAndExit := func(msg string) {
				s.logger.Print(msg)
				fsutil.Remove(s.cleanSnapshotPath)
				s.logger.Fatal("removed clean snapshot marker file. Aborting now, but restarting is safe and can be attempted")
			}

			// Whatever happens, unblock snapshotting. This is critical because we
			// locked snapshotting before this goroutine launched.
			defer s.snapshotCAS.End()
			if fp.CRC32 == 0 {
				return
			}
			sum, dur, err := rsum.CRC32WithTiming(s.dbPath)
			if err != nil {
				cleanupAndExit(fmt.Sprintf("failed to calculate CRC32 of database file during clean snapshot check: %s", err))
			}
			if sum != fp.CRC32 {
				if s.crcBadHandler != nil {
					// This is a path for test-coverage reasons only.
					s.crcBadHandler(fp.CRC32, sum)
					return
				}
				// Fall back to the older IEEE CRC32 format to check for upgrading from v9.
				s.logger.Println("falling back to IEEE CRC32 calculation for clean snapshot check")
				sum, err = rsum.CRC32IEEE(s.dbPath)
				if err != nil {
					cleanupAndExit(fmt.Sprintf("failed to calculate IEEE CRC32 of database file during clean snapshot check: %s", err))
				}
				if sum != fp.CRC32 {
					cleanupAndExit("CRC32 checksum mismatch during clean snapshot check")
				}
			}
			s.logger.Printf("clean snapshot check CRC32 matched, calculation took %s", dur)
		}()

		s.logger.Printf("detected successful prior snapshot operation, skipping restore")
		raftConfig.NoSnapshotRestoreOnStart = true
		removeDBFiles = false
		s.fsmIdx.Store(li)
		s.fsmTerm.Store(tm)
		s.dbAppliedIdx.Store(li)
		stats.Add(numRestoresStartSkipped, 1)
		s.numSnapshotsSkipped.Add(1)
		return nil
	}(); err != nil {
		return fmt.Errorf("failed to check for clean snapshot file: %s", err)
	}

	// Create the Raft log store and verify it.
	raftDBSize, err := fsutil.FileSizeExists(s.raftDBPath)
	if err != nil {
		return fmt.Errorf("failed to determine size of Raft log: %s", err)
	}
	s.boltStore, err = rlog.New(s.raftDBPath, s.NoFreeListSync)
	if err != nil {
		return fmt.Errorf("new log store: %s", err)
	}
	fi, li, err := s.boltStore.Indexes()
	if err != nil {
		return fmt.Errorf("failed to retrieve log store indexes: %s", err)
	}
	s.logger.Println(raftLogInfoMessage(raftDBSize, fi, li))
	if fi != 0 && li != 0 {
		err = s.boltStore.GetLog(fi, &raft.Log{})
		if err != nil {
			return fmt.Errorf("failed to retrieve first log entry at index %d: %s", fi, err)
		}
		err = s.boltStore.GetLog(li, &raft.Log{})
		if err != nil {
			return fmt.Errorf("failed to retrieve last log entry at index %d: %s", li, err)
		}
	}
	s.raftStable = s.boltStore
	s.raftLog, err = raft.NewLogCache(raftLogCacheSize, s.boltStore)
	if err != nil {
		return fmt.Errorf("new cached store: %s", err)
	}

	// Request to recover node?
	if recoveringNode {
		s.logger.Printf("attempting node recovery using %s", s.peersPath)
		config, err := raft.ReadConfigJSON(s.peersPath)
		if err != nil {
			return fmt.Errorf("failed to read peers file: %s", err.Error())
		}

		// Recovering a node invalidates any existing SQLite file.
		if err := s.discardSnapshotBaseline(); err != nil {
			return fmt.Errorf("failed to discard snapshot baseline during RecoverNode: %w", err)
		}
		if err = RecoverNode(s.raftDir, s.dbConf, s.logger, s.raftLog,
			s.boltStore, s.snapshotStore, s.raftTn, config); err != nil {
			return fmt.Errorf("failed to recover node: %s", err.Error())
		}
		if err := fsutil.Rename(s.peersPath, s.peersInfoPath); err != nil {
			return fmt.Errorf("failed to move %s after recovery: %s", s.peersPath, err.Error())
		}
		s.logger.Printf("node recovered successfully using %s", s.peersPath)
		stats.Add(numRecoveries, 1)
	}

	// Extensions, foreign keys and query logging apply to every connection.
	// CDC hooks apply to the writer only, since only it changes the database.
	// The configuration is kept by the database, so it is applied again to
	// every connection opened after the database is swapped.
	s.dbCfg = sql.NewConfig(sql.ConnConfig{
		Extensions:  s.dbConf.Extensions,
		ForeignKeys: s.dbConf.FKConstraints,
		QueryLogger: s.dbConf.QueryLogger,
	}, true)
	s.dbCfg.MaxReaders = s.MaxReadOnlyConns
	if s.cdcConf != nil {
		s.cdcCollator = sql.NewCDCCollator()
		s.dbCfg.Writer.PreUpdateHook = s.cdcCollator.PreupdateHook
		s.dbCfg.Writer.PreUpdateTableRe = s.cdcConf.TableRe
		s.dbCfg.Writer.PreUpdateRowIDsOnly = s.cdcConf.RowIDsOnly
		s.dbCfg.Writer.CommitHook = s.cdcCollator.CommitHook
		s.dbCfg.Writer.RollbackHook = s.cdcCollator.RollbackHook
	}

	s.db, err = createDBOnDisk(s.dbPath, s.dbCfg, removeDBFiles)
	if err != nil {
		return fmt.Errorf("failed to create on-disk database: %s", err)
	}
	s.checkpointer = s.db

	// Clean up any files from aborted operations. This tries to catch the case where scratch files
	// were created in the Raft directory, not cleaned up, and then the node was restarted with an
	// explicit SQLite path set. The only way a Staging Directory should be present is if a snapshot
	// operation was in progress and the node crashed.
	if err := fsutil.RemoveAll(s.walStagingDir); err != nil {
		return fmt.Errorf("failed to remove pre-existing WAL staging directory: %s", err.Error())
	}
	for _, pattern := range []string{
		restoreScratchPattern,
		bootScratchPattern,
		backupScratchPattern} {
		for _, dir := range []string{s.raftDir, s.dbDir} {
			files, err := filepath.Glob(filepath.Join(dir, pattern))
			if err != nil {
				return fmt.Errorf("failed to locate temporary files for pattern %s: %s", pattern, err.Error())
			}
			for _, f := range files {
				if err := fsutil.Remove(f); err != nil {
					return fmt.Errorf("failed to remove temporary file %s: %s", f, err.Error())
				}
			}
		}
	}

	// If Raft will restore from a snapshot on start, verify the snapshot's
	// integrity now, so the cost and any corruption are surfaced explicitly at
	// startup before Raft reads it. If we won't restore on start (e.g. the clean
	// snapshot fast path), this is skipped: the check then runs lazily the first
	// time snapshot data is actually used -- a reap, a snapshot transfer to a
	// peer, or a later restore.
	if !raftConfig.NoSnapshotRestoreOnStart {
		if err := snapshotStore.EnsureVerify(); err != nil {
			return fmt.Errorf("snapshot integrity check failed: %s", err)
		}
	}

	// Instantiate the Raft system.
	ra, err := raft.NewRaft(raftConfig, NewFSM(s), s.raftLog, s.raftStable, s.snapshotStore, s.raftTn)
	if err != nil {
		return fmt.Errorf("creating the raft system failed: %s", err)
	}
	s.raft = ra

	// Open the observer channels.
	s.observerChan = make(chan raft.Observation, observerChanLen)
	s.observer = raft.NewObserver(s.observerChan, false, func(o *raft.Observation) bool {
		_, isLeaderChange := o.Data.(raft.LeaderObservation)
		_, isFailedHeartBeat := o.Data.(raft.FailedHeartbeatObservation)
		return isLeaderChange || isFailedHeartBeat
	})

	// Register and listen for leader changes.
	s.raft.RegisterObserver(s.observer)
	s.observerClose, s.observerDone = s.observe()

	// WAL-size triggered snapshotting.
	s.snapshotWClose, s.snapshotWDone = s.runWALSnapshotting()

	if err := s.initVacuumTime(); err != nil {
		return fmt.Errorf("failed to initialize auto-vacuum times: %s", err.Error())
	}
	if s.AutoOptimizeInterval > 0 {
		s.autoOptimizeClose, s.autoOptimizeDone = s.runAutoOptimize()
	}
	return nil
}

// Bootstrap executes a cluster bootstrap on this node, using the given
// Servers as the configuration.
func (s *Store) Bootstrap(servers ...*Server) error {
	fut := s.raft.BootstrapCluster(raft.Configuration{
		Servers: Servers(servers).RaftServers(),
	})
	return fut.Error()
}

// getServerAddressByID returns the server address for the given server ID.
// It returns an error if the server ID is not found in the cluster configuration.
func (s *Store) getServerAddressByID(id string) (raft.ServerAddress, error) {
	server, err := s.getServerByID(id)
	if err != nil {
		return "", err
	}
	return server.Address, nil
}

// getServerByID returns the Raft configuration entry for the node with the
// given ID. ErrNodeNotFound is returned if no such node is in the cluster.
func (s *Store) getServerByID(id string) (raft.Server, error) {
	configFuture := s.raft.GetConfiguration()
	if configFuture.Error() != nil {
		return raft.Server{}, configFuture.Error()
	}

	config := configFuture.Configuration()
	for _, server := range config.Servers {
		if string(server.ID) == id {
			return server, nil
		}
	}

	return raft.Server{}, ErrNodeNotFound
}

// Stepdown forces this node to relinquish leadership to another node in
// the cluster. If this node is not the leader, and 'wait' is true, an error
// will be returned. If id is non-empty, leadership will be transferred to the
// node with the given ID.
func (s *Store) Stepdown(wait bool, id string) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	if lid, err := s.LeaderID(); id != "" && err == nil && lid == id {
		return fmt.Errorf("cannot step down to the current Leader")
	}

	var f raft.Future
	if id == "" {
		// Transfer leadership to any available node
		s.logger.Printf("stepping down from leadership, transferring to any available node")
		f = s.raft.LeadershipTransfer()
	} else {
		// Transfer leadership to specific node
		targetAddr, err := s.getServerAddressByID(id)
		if err != nil {
			return err
		}

		// Transfer leadership to the specific node
		s.logger.Printf("stepping down from leadership, transferring to node %s at %s", id, targetAddr)
		f = s.raft.LeadershipTransferToServer(raft.ServerID(id), targetAddr)
	}

	if !wait {
		return nil
	}
	if f.Error() == raft.ErrNotLeader {
		return ErrNotLeader
	}
	return f.Error()
}

// RegisterSnapshotSync registers a channel that will receive a channel
// that is closed when a snapshot operation is about to begin. This is used
// to coordinate activities that should be handled before a snapshot is taken.
func (s *Store) RegisterSnapshotSync(ch chan<- chan struct{}) {
	s.snapshotSync.Register(ch)
}

// RegisterReadyChannel registers a channel that must be closed before the
// store is considered "ready" to serve requests.
func (s *Store) RegisterReadyChannel(ch <-chan struct{}) {
	s.readyChans.Register(ch)
}

// Ready returns true if the Store is ready to serve requests. Ready is
// defined as:
// - the Store is open
// - all registered channels are closed
// - the Store has a Leader
func (s *Store) Ready() bool {
	return s.open.Is() && s.readyChans.Ready() && s.HasLeader()
}

// Committed blocks until the local commit index is greater than or
// equal to the Leader index, as checked when the function is called.
// It returns the committed index. If the Leader index is 0, then the
// system waits until the commit index is at least 1.
func (s *Store) Committed(timeout time.Duration) (uint64, error) {
	lci, err := s.LeaderCommitIndex()
	if err != nil {
		return lci, err
	}
	return lci, s.WaitForCommitIndex(max(1, lci), timeout)
}

// Close closes the store. If wait is true, waits for a graceful shutdown.
func (s *Store) Close(wait bool) (retErr error) {
	defer func() {
		if retErr == nil {
			s.logger.Printf("store closed with node ID %s, listening on %s", s.raftID, s.ly.Addr().String())
			s.open.Unset()
		}
	}()
	if !s.open.Is() {
		// Protect against closing already-closed resources, such as channels.
		return nil
	}

	// Stop proposing maintenance writes before taking the final snapshot.
	if s.autoOptimizeClose != nil {
		close(s.autoOptimizeClose)
		<-s.autoOptimizeDone
		s.autoOptimizeClose = nil
	}

	if !s.NoSnapshotOnClose {
		// Snapshot before closing to minimize startup time on next open.
		startT := time.Now()
		if err := s.Snapshot(0); err != nil {
			if !errors.Is(err, ErrNothingNewToSnapshot) &&
				!strings.Contains(err.Error(), "wait until the configuration entry at") {
				s.logger.Printf("pre-close snapshot failed: %s", err.Error())
			}
		}
		s.logger.Println("snapshot-on-close took ", time.Since(startT))
	}

	if err := s.snapshotCAS.BeginWithRetry("close", 10*time.Second, 10*time.Millisecond); err != nil {
		return err
	}
	defer s.snapshotCAS.End()

	s.dechunkManager.Close()

	close(s.observerClose)
	<-s.observerDone

	close(s.snapshotWClose)
	<-s.snapshotWDone

	f := s.raft.Shutdown()
	if wait {
		if f.Error() != nil {
			return f.Error()
		}
	}
	if err := s.raftTn.Close(); err != nil {
		return err
	}

	// Stop the snapshot store reaper goroutine now that Raft is down.
	if err := s.snapshotStore.Close(); err != nil {
		return err
	}

	// Only shut down Bolt and SQLite when Raft is done.
	if err := s.db.Close(); err != nil {
		return err
	}
	if err := s.boltStore.Close(); err != nil {
		return err
	}
	return nil
}

// Barrier blocks until all preceding operations have been applied to the database.
// Must be called on the Leader or an error will be returned.
func (s *Store) Barrier() error {
	f := s.raft.Barrier(s.ApplyTimeout)
	return f.Error()
}

// WaitForCommitIndex blocks until the local Raft commit index is equal to
// or greater than the given index, or the timeout expires.
func (s *Store) WaitForCommitIndex(idx uint64, timeout time.Duration) error {
	check := func() bool {
		return s.raft.CommitIndex() >= idx
	}
	return rsync.NewPollTrue(check, commitEquivalenceDelay, timeout).Run("commit index")
}

// DBAppliedIndex returns the index of the last Raft log that changed the
// underlying database. This is usually the index of a log entry that
// actually changed the database, but in the event of a snapshot restore
// will be the last index associated with the snapshot. If the index is unknown
// then 0 is returned.
func (s *Store) DBAppliedIndex() uint64 {
	return s.dbAppliedIdx.Load()
}

// AppliedIndex returns the index of the last Raft log entry sent to the FSM
// by the Raft system. This does not mean that the log entry has actually been
// applied to the database.
func (s *Store) AppliedIndex() uint64 {
	return s.raft.AppliedIndex()
}

// IsLeader is used to determine if the current node is the cluster leader
func (s *Store) IsLeader() bool {
	if !s.open.Is() {
		return false
	}
	return s.raft.State() == raft.Leader
}

// HasLeader returns true if the cluster has a leader, false otherwise.
func (s *Store) HasLeader() bool {
	if !s.open.Is() {
		return false
	}
	leader, _ := s.raft.LeaderWithID()
	return leader != ""
}

// IsVoter returns true if the current node is a voter in the cluster. If there
// is no reference to the current node in the current cluster configuration then
// false will also be returned.
func (s *Store) IsVoter() (bool, error) {
	if !s.open.Is() {
		return false, ErrNotOpen
	}
	cfg := s.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return false, err
	}
	for _, srv := range cfg.Configuration().Servers {
		if srv.ID == raft.ServerID(s.raftID) {
			return srv.Suffrage == raft.Voter, nil
		}
	}
	return false, nil
}

// State returns the current node's Raft state
func (s *Store) State() ClusterState {
	if !s.open.Is() {
		return Unknown
	}
	state := s.raft.State()
	switch state {
	case raft.Leader:
		return Leader
	case raft.Candidate:
		return Candidate
	case raft.Follower:
		return Follower
	case raft.Shutdown:
		return Shutdown
	default:
		return Unknown
	}
}

// LastVacuumTime returns the time of the last automatic VACUUM.
func (s *Store) LastVacuumTime() (time.Time, error) {
	return s.getKeyTime(lastVacuumTimeKey)
}

// Path returns the path to the store's storage directory.
func (s *Store) Path() string {
	return s.raftDir
}

// Addr returns the address of the store.
func (s *Store) Addr() string {
	if !s.open.Is() {
		return ""
	}
	return string(s.raftTn.LocalAddr())
}

// ID returns the Raft ID of the store.
func (s *Store) ID() string {
	return s.raftID
}

// Leader returns the current Raft leader, if one exists.
func (s *Store) Leader() (*Server, error) {
	if !s.open.Is() {
		return nil, ErrNotOpen
	}
	addr, id := s.raft.LeaderWithID()
	if addr == "" || id == "" {
		return nil, ErrLeaderNotFound
	}
	return &Server{
		ID:       string(id),
		Addr:     string(addr),
		Suffrage: proto.Suffrage_VOTER,
	}, nil
}

// LeaderAddr returns the address of the current leader. Returns a
// blank string if there is no leader or if the Store is not open.
func (s *Store) LeaderAddr() (string, error) {
	if !s.open.Is() {
		return "", nil
	}
	addr, _ := s.raft.LeaderWithID()
	return string(addr), nil
}

// LeaderID returns the node ID of the Raft leader. Returns a
// blank string if there is no leader or if the Store is not open.
func (s *Store) LeaderID() (string, error) {
	if !s.open.Is() {
		return "", nil
	}
	_, id := s.raft.LeaderWithID()
	return string(id), nil
}

// LeaderWithID is used to return the current leader address and ID of the cluster.
// It may return empty strings if there is no current leader or the leader is unknown.
func (s *Store) LeaderWithID() (string, string) {
	if !s.open.Is() {
		return "", ""
	}
	addr, id := s.raft.LeaderWithID()
	return string(addr), string(id)
}

// HasLeaderID returns true if the cluster has a leader ID, false otherwise.
func (s *Store) HasLeaderID() bool {
	if !s.open.Is() {
		return false
	}
	_, id := s.raft.LeaderWithID()
	return id != ""
}

// Followers returns the list of followers in the cluster, sorted by ID ascending.
// This is a point-in-time snapshot of the followers, and may not reflect the
// current state of the cluster if the cluster leadership subsequently changes
// or changes while this function is running. It is useful for testing purposes
// where leadership is not expected to change while the function is running.
func (s *Store) Followers() ([]*Server, error) {
	if !s.open.Is() {
		return nil, ErrNotOpen
	}

	f := s.raft.GetConfiguration()
	if f.Error() != nil {
		return nil, f.Error()
	}
	servers := f.Configuration().Servers
	if len(servers) == 0 {
		return nil, ErrClusterNotFound
	}

	_, id := s.raft.LeaderWithID()
	if id == "" {
		return nil, ErrLeaderNotFound
	}

	followers := make([]*Server, 0, len(servers)-1)
	for i := range servers {
		if servers[i].ID != id && servers[i].Suffrage == raft.Voter {
			followers = append(followers, &Server{
				ID:       string(servers[i].ID),
				Addr:     string(servers[i].Address),
				Suffrage: proto.Suffrage_VOTER,
			})
		}
	}

	sort.Sort(Servers(followers))
	return followers, nil
}

// CommitIndex returns the Raft commit index.
func (s *Store) CommitIndex() (uint64, error) {
	if !s.open.Is() {
		return 0, ErrNotOpen
	}
	return s.raft.CommitIndex(), nil
}

// LeaderCommitIndex returns the Raft leader commit index, as indicated
// by the latest AppendEntries RPC. If this node is the Leader then the
// commit index is returned directly from the Raft object.
func (s *Store) LeaderCommitIndex() (uint64, error) {
	if !s.open.Is() {
		return 0, ErrNotOpen
	}
	if s.raft.State() == raft.Leader {
		return s.raft.CommitIndex(), nil
	}
	return s.raftTn.LeaderCommitIndex(), nil
}

// Nodes returns the slice of nodes in the cluster, sorted by ID ascending.
func (s *Store) Nodes() ([]*Server, error) {
	if !s.open.Is() {
		return nil, ErrNotOpen
	}

	f := s.raft.GetConfiguration()
	if f.Error() != nil {
		return nil, f.Error()
	}

	rs := f.Configuration().Servers
	servers := make([]*Server, len(rs))
	for i := range rs {
		servers[i] = &Server{
			ID:       string(rs[i].ID),
			Addr:     string(rs[i].Address),
			Suffrage: command.SuffrageFromString(rs[i].Suffrage.String()),
		}
	}

	sort.Sort(Servers(servers))
	return servers, nil
}

// IsStandalone returns true if the Store is in a single-node cluster,
// that single node being itself. If the Store is unable to determine
// its state, it also returns false.
func (s *Store) IsStandalone() bool {
	nodes, err := s.Nodes()
	if err != nil {
		return false
	}
	return len(nodes) == 1 && nodes[0].ID == s.raftID
}

// WaitForRemoval blocks until a node with the given ID is removed from the
// cluster or the timeout expires.
func (s *Store) WaitForRemoval(id string, timeout time.Duration) error {
	check := func() bool {
		nodes, err := s.Nodes()
		return err == nil && !Servers(nodes).Contains(id)
	}
	err := rsync.NewPollTrue(check, appliedWaitDelay, timeout).Run("removal")
	if err != nil {
		return ErrWaitForRemovalTimeout
	}
	return nil
}

// WaitForLeader blocks until a leader is detected, or the timeout expires.
func (s *Store) WaitForLeader(timeout time.Duration) (string, error) {
	var leaderAddr string
	check := func() bool {
		var chkErr error
		leaderAddr, chkErr = s.LeaderAddr()
		return chkErr == nil && leaderAddr != ""
	}
	err := rsync.NewPollTrue(check, leaderWaitDelay, timeout).Run("leader")
	if err != nil {
		return "", ErrWaitForLeaderTimeout
	}
	return leaderAddr, err
}

// SetRequestCompression allows low-level control over the compression threshold
// for the request marshaler.
func (s *Store) SetRequestCompression(batch, size int) {
	s.reqMarshaller.BatchThreshold = batch
	s.reqMarshaller.SizeThreshold = size
}

// RaftStats returns local Raft progress without querying SQLite or contacting peers.
func (s *Store) RaftStats() (map[string]any, error) {
	if !s.open.Is() {
		return nil, ErrNotOpen
	}
	// Read applied before commit so that progress during collection cannot
	// make the applied index appear ahead of the commit index.
	applied := s.raft.AppliedIndex()
	return map[string]any{
		"role":          s.raft.State().String(),
		"term":          s.raft.CurrentTerm(),
		"commit_index":  s.raft.CommitIndex(),
		"applied_index": applied,
	}, nil
}

// Stats returns stats for the store.
func (s *Store) Stats() (map[string]any, error) {
	if !s.open.Is() {
		return map[string]any{
			"open": false,
		}, nil
	}

	dbStatus, err := s.db.Stats()
	if err != nil {
		stats.Add(numDBStatsErrors, 1)
		s.logger.Printf("failed to get database stats: %s", err.Error())
	}

	nodes, err := s.Nodes()
	if err != nil {
		return nil, err
	}
	leaderAddr, leaderID := s.LeaderWithID()

	// Perform type-conversion to actual numbers where possible.
	raftStats := make(map[string]any)
	for k, v := range s.raft.Stats() {
		if s, err := strconv.ParseInt(v, 10, 64); err != nil {
			raftStats[k] = v
		} else {
			raftStats[k] = s
		}
	}
	rLogSz, err := fsutil.FileSizeExists(s.raftDBPath)
	if err != nil {
		return nil, err
	}
	raftStats["log_size"] = rLogSz
	raftStats["log_size_friendly"] = friendlyBytes(uint64(rLogSz))
	raftStats["voter"], err = s.IsVoter()
	if err != nil {
		return nil, err
	}
	raftStats["bolt"] = s.boltStore.Stats()
	raftStats["transport"] = s.raftTn.Stats()
	raftStats["config"] = RaftConfigAsJSON(s.raftConfig())

	dirSz, err := fsutil.DirSize(s.raftDir)
	if err != nil {
		return nil, err
	}

	status := map[string]any{
		"open":             s.open.Is(),
		"node_id":          s.raftID,
		"raft":             raftStats,
		"fsm_index":        s.fsmIdx.Load(),
		"fsm_term":         s.fsmTerm.Load(),
		"fsm_update_time":  s.fsmUpdateTime.Load(),
		"strong_read_term": s.strongReadTerm.Load(),
		"db_applied_index": s.dbAppliedIdx.Load(),
		"addr":             s.Addr(),
		"leader": map[string]string{
			"node_id": leaderID,
			"addr":    leaderAddr,
		},
		"leader_appended_at_time": s.appendedAtTime.Load(),
		"ready":                   s.Ready(),
		"observer": map[string]uint64{
			"observed": s.observer.GetNumObserved(),
			"dropped":  s.observer.GetNumDropped(),
		},
		"cdc": map[string]any{
			"enabled": s.cdcConf != nil,
		},
		"apply_timeout":          s.ApplyTimeout.String(),
		"heartbeat_timeout":      s.HeartbeatTimeout.String(),
		"election_timeout":       s.ElectionTimeout.String(),
		"commit_timeout":         s.CommitTimeout.String(),
		"snapshot_threshold":     s.SnapshotThreshold,
		"snapshot_interval":      s.SnapshotInterval.String(),
		"snapshot_cas":           s.snapshotCAS.Stats(),
		"reap_timeout":           s.ReapTimeout.String(),
		"reap_read_only_timeout": s.ReapReadOnlyTimeout.String(),
		"no_freelist_sync":       s.NoFreeListSync,
		"trailing_logs":          s.numTrailingLogs,
		"request_marshaler":      s.reqMarshaller.Stats(),
		"nodes":                  nodes,
		"dir":                    s.raftDir,
		"dir_size":               dirSz,
		"dir_size_friendly":      friendlyBytes(uint64(dirSz)),
		"sqlite3":                dbStatus,
		"db_conf":                s.dbConf,
	}

	if s.AutoVacInterval > 0 {
		bt, err := s.getKeyTime(baseVacuumTimeKey)
		if err != nil {
			return nil, err
		}

		avm := map[string]any{}
		if lvt, err := s.LastVacuumTime(); err == nil {
			avm["last_vacuum"] = lvt
			bt = lvt
		}
		avm["next_vacuum_after"] = bt.Add(s.AutoVacInterval)
		status["auto_vacuum"] = avm
	}

	// Snapshot stats may be in flux if a snapshot is in progress. Only
	// report them if they are available.
	snapsStats, err := s.snapshotStore.Stats()
	if err == nil {
		status["snapshot_store"] = snapsStats
	}
	return status, nil
}

// Execute executes queries that return no rows, but do modify the database.
func (s *Store) Execute(ctx context.Context, ex *proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, uint64, error) {
	s.throttler.Delay(ctx)

	p := (*PragmaCheckRequest)(ex.Request)
	if err := p.Check(); err != nil {
		return nil, 0, err
	}

	if !s.open.Is() {
		return nil, 0, ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	if s.raft.State() != raft.Leader {
		return nil, 0, ErrNotLeader
	}
	if !s.Ready() {
		return nil, 0, ErrNotReady
	}
	return s.execute(ex)
}

func (s *Store) execute(ex *proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, uint64, error) {
	b, compressed, err := s.tryCompress(ex)
	if err != nil {
		return nil, 0, err
	}

	c := &proto.Command{
		Type:       proto.Command_COMMAND_TYPE_EXECUTE,
		SubCommand: b,
		Compressed: compressed,
	}

	b, err = command.Marshal(c)
	if err != nil {
		return nil, 0, err
	}

	af := s.raft.Apply(b, s.ApplyTimeout)
	if af.Error() != nil {
		if af.Error() == raft.ErrNotLeader {
			return nil, 0, ErrNotLeader
		}
		return nil, 0, af.Error()
	}
	r := af.Response().(*fsmExecuteQueryResponse)
	return r.results, af.Index(), r.error
}

// Query executes queries that return rows, and do not modify the database.
// If the request read consistency level is LINEARIZABLE, that level may be
// upgraded to STRONG if the Store determines that is necessary to guarantee
// a linearizable read.
func (s *Store) Query(ctx context.Context, qr *proto.QueryRequest) (rows []*proto.QueryRows, level proto.ConsistencyLevel, raftIndex uint64, retErr error) {
	p := (*PragmaCheckRequest)(qr.Request)
	if err := p.Check(); err != nil {
		return nil, 0, 0, err
	}

	if !s.open.Is() {
		return nil, 0, 0, ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}

	level, retErr = s.resolveAutoLevel(qr.Level)
	if retErr != nil {
		return nil, 0, 0, retErr
	}

	readTerm := s.raft.CurrentTerm()
	if level == proto.ConsistencyLevel_LINEARIZABLE {
		err := s.waitForLinearizableRead(readTerm, qr.LinearizableTimeout)
		if err != nil {
			if err == ErrStrongReadNeeded {
				level = proto.ConsistencyLevel_STRONG
				s.numLRUpgraded.Add(1)
			} else {
				return nil, 0, 0, err
			}
		}
	}

	if level == proto.ConsistencyLevel_STRONG {
		if s.raft.State() != raft.Leader {
			return nil, 0, 0, ErrNotLeader
		}

		if !s.Ready() {
			return nil, 0, 0, ErrNotReady
		}

		b, compressed, err := s.tryCompress(qr)
		if err != nil {
			return nil, 0, 0, err
		}
		c := &proto.Command{
			Type:       proto.Command_COMMAND_TYPE_QUERY,
			SubCommand: b,
			Compressed: compressed,
		}

		b, err = command.Marshal(c)
		if err != nil {
			return nil, 0, 0, err
		}

		af := s.raft.Apply(b, s.ApplyTimeout)
		if af.Error() != nil {
			if af.Error() == raft.ErrNotLeader || af.Error() == raft.ErrLeadershipLost {
				return nil, 0, 0, ErrNotLeader
			}
			return nil, 0, 0, af.Error()
		}
		// It's possible that the term has changed since we read it. But that's OK,
		// worst case it will just mean another Strong read. It would be worse to
		// store the current term, which could be later than when the strong read
		// was performed.
		s.strongReadTerm.Store(readTerm)
		r := af.Response().(*fsmQueryResponse)
		return r.rows, level, af.Index(), r.error
	}

	if level == proto.ConsistencyLevel_WEAK && s.raft.State() != raft.Leader {
		return nil, 0, 0, ErrNotLeader
	}
	if level == proto.ConsistencyLevel_NONE && s.isStaleRead(qr.Freshness, qr.FreshnessStrict) {
		return nil, 0, 0, ErrStaleRead
	}

	rows, err := s.db.QueryWithContext(ctx, qr.Request, qr.Timings)
	return rows, level, 0, err
}

// VerifyLeader checks that the current node is the Raft leader.
func (s *Store) VerifyLeader() (retErr error) {
	if !s.open.Is() {
		return ErrNotOpen
	}
	startT := time.Now()
	defer func() {
		if retErr == nil {
			stats.Add(numVerifyLeader, 1)
			recordDuration(verifyLeaderDuration, startT)
		} else {
			stats.Add(numVerifyLeaderFailed, 1)
		}
	}()
	future := s.raft.VerifyLeader()
	if err := future.Error(); err != nil {
		if err == raft.ErrNotLeader || err == raft.ErrLeadershipLost {
			return ErrNotLeader
		}
		return fmt.Errorf("failed to verify leader: %s", err.Error())
	}
	return nil
}

// Request processes a request that may contain both Executes and Queries.
func (s *Store) Request(ctx context.Context, eqr *proto.ExecuteQueryRequest) ([]*proto.ExecuteQueryResponse, uint64, uint64, error) {
	p := (*PragmaCheckRequest)(eqr.Request)
	if err := p.Check(); err != nil {
		return nil, 0, 0, err
	}

	if !s.open.Is() {
		return nil, 0, 0, ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}

	nRW, nRO := s.RORWCount(eqr)
	isLeader := s.raft.State() == raft.Leader

	level, err := s.resolveAutoLevel(eqr.Level)
	if err != nil {
		return nil, 0, 0, err
	}

	// See the Query() code for a full explanation of this.
	readTerm := s.raft.CurrentTerm()
	if level == proto.ConsistencyLevel_LINEARIZABLE {
		err := s.waitForLinearizableRead(readTerm, eqr.LinearizableTimeout)
		if err != nil {
			if err == ErrStrongReadNeeded {
				level = proto.ConsistencyLevel_STRONG
				s.numLRUpgraded.Add(1)
			} else {
				return nil, 0, 0, err
			}
		}
	}

	if nRW == 0 && level != proto.ConsistencyLevel_STRONG {
		// It's a little faster just to do a Query of the DB if we know there is no need
		// for consensus.
		convertFn := func(qr []*proto.QueryRows) []*proto.ExecuteQueryResponse {
			resp := make([]*proto.ExecuteQueryResponse, len(qr))
			for i := range qr {
				resp[i] = &proto.ExecuteQueryResponse{
					Result: &proto.ExecuteQueryResponse_Q{Q: qr[i]},
				}
			}
			return resp
		}

		if level == proto.ConsistencyLevel_NONE && s.isStaleRead(eqr.Freshness, eqr.FreshnessStrict) {
			return nil, 0, 0, ErrStaleRead
		} else if level == proto.ConsistencyLevel_WEAK {
			if !isLeader {
				return nil, 0, 0, ErrNotLeader
			}
		}
		qr, err := s.db.QueryWithContext(ctx, eqr.Request, eqr.Timings)
		return convertFn(qr), uint64(nRW), 0, err
	}

	// At least one write in the request, or STRONG consistency requested, so
	// we need to go through consensus. Check that we can do that.
	if !isLeader {
		return nil, 0, 0, ErrNotLeader
	}
	if !s.Ready() {
		return nil, 0, 0, ErrNotReady
	}

	// Enforce throttling since we're probably about to make changes to the database.
	if err := s.throttler.Delay(ctx); err != nil {
		return nil, 0, 0, err
	}

	// A database timeout must not be applied to a write. Every node must
	// reach the same result when it applies a write, and a timeout would let
	// a slow node fail a write which the other nodes complete.
	if nRW > 0 {
		eqr.Request.DbTimeout = 0
	}

	// Send the request through consensus.
	b, compressed, err := s.tryCompress(eqr)
	if err != nil {
		return nil, 0, 0, err
	}
	c := &proto.Command{
		Type:       proto.Command_COMMAND_TYPE_EXECUTE_QUERY,
		SubCommand: b,
		Compressed: compressed,
	}
	b, err = command.Marshal(c)
	if err != nil {
		return nil, 0, 0, err
	}

	af := s.raft.Apply(b, s.ApplyTimeout)
	if af.Error() != nil {
		if af.Error() == raft.ErrNotLeader {
			return nil, 0, 0, ErrNotLeader
		}
		return nil, 0, 0, af.Error()
	}
	r := af.Response().(*fsmExecuteQueryResponse)

	// If we sent any reads through consensus they were strong reads by definition.
	// Update our strong read term.
	if nRO > 0 {
		s.strongReadTerm.Store(readTerm)
	}

	return r.results, uint64(nRW), af.Index(), r.error
}

// Backup writes a consistent snapshot of the underlying database to dst. This
// can be called while writes are being made to the system. The backup may fail
// if the system is actively snapshotting. The client can just retry in this case.
//
// If vacuum is not true the copy is written directly to dst, optionally in compressed
// form, without any intermediate temporary files.
//
// If vacuum is true, then a VACUUM is performed on the database before the backup
// is made. If compression is false, and dst is an os.File, then the vacuumed copy
// will be written directly to that file. Otherwise a temporary file will be created,
// and that temporary file copied to dst. The function returns the number of bytes
// written to dst, including any bytes written before a streaming error.
func (s *Store) Backup(ctx context.Context, br *proto.BackupRequest, dst io.Writer) (n int, retErr error) {
	if !s.open.Is() {
		return 0, ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if br.Vacuum && br.Format != proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY {
		return 0, ErrInvalidBackupFormat
	}

	startT := time.Now()
	defer func() {
		if retErr == nil {
			stats.Add(numBackups, 1)
			if s.logBackup() {
				dbFileSz, _ := s.db.FileSize()
				s.logger.Printf("%s database file backed up in %s",
					friendlyBytes(uint64(dbFileSz)), time.Since(startT))
			}
		}
	}()

	if br.Leader && s.raft.State() != raft.Leader {
		return 0, ErrNotLeader
	}

	cw := progress.NewCountingWriter(dst)
	defer func() {
		// Count after any gzip writer has closed and written its footer.
		n += int(cw.Count())
	}()

	switch br.Format {
	case proto.BackupRequest_BACKUP_REQUEST_FORMAT_BINARY:
		var srcFD *os.File
		var err error
		if br.Vacuum {
			if !br.Compress {
				if f, ok := dst.(*os.File); ok {
					// Fast path, just vacuum directly to the destination.
					sz, err := s.db.Backup(f.Name(), br.Vacuum)
					return int(sz), err
				}
			}

			srcFD, err = createTemp(s.dbDir, backupScratchPattern)
			if err != nil {
				return 0, err
			}
			defer fsutil.Remove(srcFD.Name())
			defer srcFD.Close()
			if sz, err := s.db.Backup(srcFD.Name(), br.Vacuum); err != nil {
				return int(sz), err
			}
		} else {
			// If there is data in the WAL we need to do a snapshot to ensure that the
			// backup we take of the main database file is up-to-date. Doing this check
			// is an optimization, it's not critical that it is 100% correct as we still
			// check for the "nothing new to snapshot" error anyway.
			sz, err := s.db.WALSize()
			if err != nil {
				return 0, err
			}
			if sz > 0 {
				if err := s.Snapshot(0); err != nil {
					if !errors.Is(err, ErrNothingNewToSnapshot) &&
						!strings.Contains(err.Error(), "wait until the configuration entry at") {
						return 0, fmt.Errorf("pre-backup snapshot failed: %s", err.Error())
					}
				}
			}
			// Block any snapshotting which will allow us to read the SQLite file without
			// it changing underneath us. Any incoming writes will be sent to the WAL, so
			// write traffic is not blocked during the backup process.
			if err := s.snapshotCAS.BeginWithRetry("backup", backupCASTimeout, backupCASRetryDelay); err != nil {
				return 0, ErrBackupCASFailed
			}
			defer s.snapshotCAS.End()

			// Now we can copy the SQLite file directly.
			srcFD, err = os.Open(s.dbPath)
			if err != nil {
				return 0, fmt.Errorf("failed to open database file: %s", err.Error())
			}
			defer srcFD.Close()
		}

		if br.Compress {
			var dstGz *gzip.Writer
			dstGz, err = gzip.NewWriterLevel(cw, gzip.BestSpeed)
			if err != nil {
				return 0, err
			}
			defer func() {
				err := dstGz.Close()
				if err != nil && retErr == nil {
					retErr = err
				}
			}()
			_, err = io.Copy(dstGz, srcFD)
		} else {
			_, err = io.Copy(cw, srcFD)
		}
		return 0, err
	case proto.BackupRequest_BACKUP_REQUEST_FORMAT_SQL:
		var ww io.Writer = cw
		if br.Compress {
			dstGz, err := gzip.NewWriterLevel(cw, gzip.BestSpeed)
			if err != nil {
				return 0, err
			}
			defer func() {
				err := dstGz.Close()
				if err != nil && retErr == nil {
					retErr = err
				}
			}()
			ww = dstGz
		}
		// The destination counter includes compression and is read after gzip closes.
		_, err := s.db.Dump(ww, br.Tables...)
		return 0, err
	case proto.BackupRequest_BACKUP_REQUEST_FORMAT_DELETE:
		// Create a temporary database file in DELETE mode
		tmpFD, err := createTemp(s.dbDir, backupScratchPattern)
		if err != nil {
			return 0, err
		}
		defer fsutil.Remove(tmpFD.Name())
		defer tmpFD.Close()

		// Copy the current database to the temporary file and convert to DELETE mode
		if sz, err := s.db.Backup(tmpFD.Name(), br.Vacuum); err != nil {
			return int(sz), err
		}

		// Re-open the temporary file for reading (to ensure all data is written)
		tmpReadFD, err := os.Open(tmpFD.Name())
		if err != nil {
			return 0, err
		}
		defer tmpReadFD.Close()

		// Stream the DELETE mode database to the destination
		if br.Compress {
			dstGz, err := gzip.NewWriterLevel(cw, gzip.BestSpeed)
			if err != nil {
				return 0, err
			}
			defer func() {
				err := dstGz.Close()
				if err != nil && retErr == nil {
					retErr = err
				}
			}()
			_, err = io.Copy(dstGz, tmpReadFD)
		} else {
			_, err = io.Copy(cw, tmpReadFD)
		}
		return 0, err
	}
	return 0, ErrInvalidBackupFormat
}

// Load loads an entire SQLite file into the database, sending the request
// through the Raft log.
func (s *Store) Load(ctx context.Context, lr *proto.LoadRequest) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return err
	}

	if !s.Ready() {
		return ErrNotReady
	}

	if err := s.load(lr); err != nil {
		return err
	}
	stats.Add(numLoads, 1)
	return nil
}

// load loads an entire SQLite file into the database, and is for internal use
// only. It does not check for readiness, and does not update statistics.
func (s *Store) load(lr *proto.LoadRequest) (retErr error) {
	startT := time.Now()

	b, err := command.MarshalLoadRequest(lr)
	if err != nil {
		s.logger.Printf("load failed during load-request marshalling %s", err.Error())
		return err
	}

	c := &proto.Command{
		Type:       proto.Command_COMMAND_TYPE_LOAD,
		SubCommand: b,
	}

	b, err = command.Marshal(c)
	if err != nil {
		return err
	}
	defer func() {
		if retErr == nil {
			s.logger.Printf("node loaded in %s (%d bytes)", time.Since(startT), len(b))
		}
	}()

	af := s.raft.Apply(b, s.ApplyTimeout)
	if af.Error() != nil {
		if af.Error() == raft.ErrNotLeader {
			return ErrNotLeader
		}
		s.logger.Printf("load failed during Apply: %s", af.Error())
		return af.Error()
	}
	r := af.Response().(*fsmGenericResponse)
	return r.error
}

// ReadFrom reads data from r, and loads it into the database, bypassing Raft consensus.
// Once the data is loaded, a snapshot is triggered, which then results in a system as
// if the data had been loaded through Raft consensus.
func (s *Store) ReadFrom(r io.Reader) (int64, error) {
	// Check the constraints.
	if s.raft.State() != raft.Leader {
		return 0, ErrNotLeader
	}
	nodes, err := s.Nodes()
	if err != nil {
		return 0, err
	}
	if len(nodes) != 1 {
		return 0, ErrNotSingleNode
	}

	// Write the data to a temporary file.
	f, err := createTemp(s.dbDir, bootScratchPattern)
	if err != nil {
		return 0, err
	}
	defer fsutil.Remove(f.Name())
	defer f.Close()

	cw := progress.NewCountingWriter(f)
	cm := progress.StartCountingMonitor(func(n int64) {
		s.logger.Printf("boot process installed %d bytes (%s)", n, humanize.Bytes(uint64(n)))
	}, cw)
	n, err := func() (int64, error) {
		defer cm.StopAndWait()
		defer f.Close()
		return io.Copy(cw, r)
	}()
	if err != nil {
		return n, err
	}

	// Confirm the data is a valid SQLite database.
	if !sql.IsValidSQLiteFile(f.Name()) {
		return n, fmt.Errorf("invalid SQLite data")
	}

	// Raft won't snapshot unless there is at least one unsnapshotted log entry,
	// so prep that now before we do anything destructive.
	if af, err := s.Noop("boot"); err != nil {
		return n, err
	} else if err := af.Error(); err != nil {
		return n, err
	}

	// Swap in new database file.
	if err := s.db.Swap(f.Name()); err != nil {
		return n, fmt.Errorf("error swapping database file: %v", err)
	}

	// Snapshot, so we load the new database into the Raft system.
	if err := s.snapshotStore.SetDueNext(snapshot.Full); err != nil {
		s.logger.Fatalf("failed to set full snapshot needed: %s", err)
	}
	if err := s.Snapshot(1); err != nil {
		return n, err
	}
	stats.Add(numBoots, 1)
	return n, nil
}

// Vacuum performs a VACUUM operation on the underlying database.
func (s *Store) Vacuum() error {
	return s.db.Vacuum()
}

// Database returns a copy of the underlying database. The caller MUST
// ensure that no transaction is taking place during this call, or an error may
// be returned. If leader is true, this operation is performed with a read
// consistency level equivalent to "weak". Otherwise, no guarantees are made
// about the read consistency level.
//
// http://sqlite.org/howtocorrupt.html states it is safe to do this
// as long as the database is not written to during the call.
func (s *Store) Database(leader bool) ([]byte, error) {
	if leader && s.raft.State() != raft.Leader {
		return nil, ErrNotLeader
	}
	return s.db.Serialize()
}

// CDCEventsC returns the channel on which Change Data Capture events are sent,
// if CDC is enabled. It is the caller's responsibility to ensure that the
// channel is read from, as the Store blocks when the channel is full.
func (s *Store) CDCEventsC() <-chan *proto.CDCIndexedEventGroup {
	return s.cdcOutCh
}

// Notify notifies this Store that a node is ready for bootstrapping at the
// given address. Once the number of known nodes reaches the expected level
// bootstrapping will be attempted using this Store. "Expected level" includes
// this node, so this node must self-notify to ensure the cluster bootstraps
// with the *advertised Raft address* which the Store doesn't know about.
//
// Notifying is idempotent. A node may repeatedly notify the Store without issue.
func (s *Store) Notify(nr *proto.NotifyRequest) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()

	if s.BootstrapExpect == 0 || s.bootstrapped || s.HasLeader() {
		// There is no reason this node will bootstrap.
		//
		// - Read-only nodes require that BootstrapExpect is set to 0, so this
		// block ensures that notifying a read replica node will not cause a bootstrap.
		// - If the node is already bootstrapped, then there is nothing to do.
		// - If the node already has a leader, then no bootstrapping is required.
		return nil
	}

	if _, ok := s.notifyingNodes[nr.Id]; ok {
		return nil
	}

	// Confirm that this node can resolve the remote address. This can happen due
	// to incomplete DNS records across the underlying infrastructure. If it can't
	// then don't consider this Notify attempt successful -- so the notifying node
	// will presumably try again.
	if addr, err := resolvableAddress(nr.Address); err != nil {
		return fmt.Errorf("failed to resolve %s: %w", addr, err)
	}

	s.notifyingNodes[nr.Id] = &Server{nr.Id, nr.Address, proto.Suffrage_VOTER}
	if len(s.notifyingNodes) < s.BootstrapExpect {
		return nil
	}
	s.logger.Printf("reached expected bootstrap count of %d, starting cluster bootstrap",
		s.BootstrapExpect)

	servers := make(Servers, 0, len(s.notifyingNodes))
	for _, n := range s.notifyingNodes {
		servers = append(servers, n)
	}
	raftServers := servers.RaftServers()
	bf := s.raft.BootstrapCluster(raft.Configuration{
		Servers: raftServers,
	})
	if bf.Error() != nil {
		s.logger.Printf("cluster bootstrap failed: %s", bf.Error())
	} else {
		s.logger.Printf("cluster bootstrap successful, servers: %s", raftServers)
	}
	s.bootstrapped = true
	return nil
}

// Join joins a node, identified by id and located at addr, to this store.
// The node must be ready to respond to Raft communications at that address.
//
// If the cluster already has a node with the same ID or the same address,
// but not both, the joining node replaces it. A joining node may only
// replace a node of its own type: a voter replaces a voter, and a non-voter
// replaces a non-voter. Otherwise ErrJoinSuffrageMismatch is returned and
// the cluster is left unchanged.
//
// A joining node replaces at most one node. If its ID matches one node and
// its address matches another, ErrJoinReplacesMultiple is returned and the
// cluster is left unchanged.
//
// Join calls must be serialized, so are protected internally by a mutex.
func (s *Store) Join(jr *proto.JoinRequest) error {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()

	if !s.open.Is() {
		return ErrNotOpen
	}

	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}

	id := jr.Id
	addr := jr.Address
	voter := jr.Voter

	// Confirm that this node can resolve the remote address. This can happen due
	// to incomplete DNS records across the underlying infrastructure. If it can't
	// then don't consider this join attempt successful -- so the joining node
	// will presumably try again.
	if _, err := resolvableAddress(addr); err != nil {
		return fmt.Errorf("failed to resolve %s: %w", addr, err)
	}

	configFuture := s.raft.GetConfiguration()
	if err := configFuture.Error(); err != nil {
		s.logger.Printf("failed to get raft configuration: %v", err)
		return err
	}

	// A node already in the configuration with either the joining node's ID
	// or address, but not both, is displaced by the joining node. A join may
	// only displace a node of its own type, and at most one node, so check
	// every such node before removing any.
	var displaced []raft.ServerID
	for _, srv := range configFuture.Configuration().Servers {
		sameID := srv.ID == raft.ServerID(id)
		sameAddr := srv.Address == raft.ServerAddress(addr)
		if !sameID && !sameAddr {
			continue
		}

		// If both the ID and the address are the same, then no join is
		// actually needed.
		if sameID && sameAddr {
			stats.Add(numIgnoredJoins, 1)
			s.numIgnoredJoins++
			s.logger.Printf("node %s at %s already member of cluster, ignoring join request", id, addr)
			return nil
		}

		if srvVoter := srv.Suffrage != raft.Nonvoter; srvVoter != voter {
			stats.Add(numRejectedJoins, 1)
			s.logger.Printf("rejecting join request from node %s at %s as %s, it would replace %s %s at %s",
				id, addr, prettyVoter(voter), prettyVoter(srvVoter), srv.ID, srv.Address)
			return ErrJoinSuffrageMismatch
		}
		displaced = append(displaced, srv.ID)
	}
	if len(displaced) > 1 {
		stats.Add(numRejectedJoins, 1)
		s.logger.Printf("rejecting join request from node %s at %s, it would replace nodes %v",
			id, addr, displaced)
		return ErrJoinReplacesMultiple
	}

	if len(displaced) == 1 {
		srvID := displaced[0]
		if err := s.remove(string(srvID)); err != nil {
			s.logger.Printf("failed to remove node %s: %v", srvID, err)
			return err
		}
		stats.Add(numRemovedBeforeJoins, 1)
		s.logger.Printf("removed node %s prior to rejoin with changed ID or address", srvID)
	}

	var f raft.IndexFuture
	if voter {
		f = s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, 0)
	} else {
		f = s.raft.AddNonvoter(raft.ServerID(id), raft.ServerAddress(addr), 0, 0)
	}
	if e := f.(raft.Future); e.Error() != nil {
		if e.Error() == raft.ErrNotLeader {
			return ErrNotLeader
		}
		return e.Error()
	}

	stats.Add(numJoins, 1)
	s.logger.Printf("node with ID %s, at %s, joined successfully as %s", id, addr, prettyVoter(voter))
	return nil
}

// Remove removes a node from the store.
func (s *Store) Remove(ctx context.Context, rn *proto.RemoveNodeRequest) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return err
	}

	id := rn.Id

	s.logger.Printf("received request to remove node %s", id)
	if err := s.remove(id); err != nil {
		return err
	}

	s.logger.Printf("node %s removed successfully", id)
	return nil
}

// Demote demotes a voting node to a non-voting node. The node remains a
// member of the cluster and continues to receive replicated log entries,
// but no longer participates in elections or log commitment. Only the
// Leader can demote a node. If the node is not a member of the cluster,
// ErrNodeNotFound is returned. Demoting a node which is already a
// non-voter is a no-op.
func (s *Store) Demote(ctx context.Context, dn *proto.DemoteNodeRequest) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return err
	}

	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}

	id := dn.Id
	s.logger.Printf("received request to demote node %s", id)

	server, err := s.getServerByID(id)
	if err != nil {
		return err
	}
	if server.Suffrage != raft.Voter {
		stats.Add(numIgnoredDemotes, 1)
		s.logger.Printf("node %s is already a non-voter, ignoring demote request", id)
		return nil
	}

	f := s.raft.DemoteVoter(raft.ServerID(id), 0, 0)
	if f.Error() != nil {
		if f.Error() == raft.ErrNotLeader {
			return ErrNotLeader
		}
		return f.Error()
	}

	stats.Add(numDemotes, 1)
	s.logger.Printf("node %s demoted successfully", id)
	return nil
}

// Promote promotes a non-voting node to a voting node, using the address
// the node already has in the cluster configuration. Only the Leader can
// promote a node. If the node is not a member of the cluster,
// ErrNodeNotFound is returned. Promoting a node which is already a voter
// is a no-op.
func (s *Store) Promote(ctx context.Context, pn *proto.PromoteNodeRequest) error {
	if !s.open.Is() {
		return ErrNotOpen
	}

	// Check if context is already canceled
	if err := ctx.Err(); err != nil {
		return err
	}

	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}

	id := pn.Id
	s.logger.Printf("received request to promote node %s", id)

	server, err := s.getServerByID(id)
	if err != nil {
		return err
	}
	if server.Suffrage == raft.Voter {
		stats.Add(numIgnoredPromotes, 1)
		s.logger.Printf("node %s is already a voter, ignoring promote request", id)
		return nil
	}

	f := s.raft.AddVoter(raft.ServerID(id), server.Address, 0, 0)
	if f.Error() != nil {
		if f.Error() == raft.ErrNotLeader {
			return ErrNotLeader
		}
		return f.Error()
	}

	stats.Add(numPromotes, 1)
	s.logger.Printf("node %s promoted successfully", id)
	return nil
}

// Noop writes a noop command to the Raft log. A noop command simply
// consumes a slot in the Raft log, but has no other effect on the
// system.
func (s *Store) Noop(id string) (raft.ApplyFuture, error) {
	n := &proto.Noop{
		Id: id,
	}
	b, err := command.MarshalNoop(n)
	if err != nil {
		return nil, err
	}

	c := &proto.Command{
		Type:       proto.Command_COMMAND_TYPE_NOOP,
		SubCommand: b,
	}
	bc, err := command.Marshal(c)
	if err != nil {
		return nil, err
	}

	return s.raft.Apply(bc, s.ApplyTimeout), nil
}

// RORWCount returns the number of read-only and read-write statements in the
// given ExecuteQueryRequest. EXPLAIN statements are always considered read-only.
func (s *Store) RORWCount(eqr *proto.ExecuteQueryRequest) (nRW, nRO int) {
	for _, stmt := range eqr.Request.Statements {
		sql := stmt.Sql
		if sql == "" {
			continue
		}
		if stmt.SqlExplain {
			nRO++
			continue
		}
		ro, err := s.db.StmtReadOnly(sql)
		if err == nil && ro {
			nRO++
		} else {
			nRW++
		}
	}
	return
}

// StagedWALs returns the list of WAL files in the staging directory.
func (s *Store) StagedWALs() ([]string, error) {
	return snapshot.NewStagingDir(s.walStagingDir).WALFiles()
}

// remove removes the node, with the given ID, from the cluster.
func (s *Store) remove(id string) error {
	f := s.raft.RemoveServer(raft.ServerID(id), 0, 0)
	if f.Error() == raft.ErrNotLeader {
		return ErrNotLeader
	}
	return f.Error()
}

// initVacuumTime initializes the last vacuum times in the Config store.
// If auto-vacuum is disabled, then all auto-vacuum related state is removed.
// If enabled, but no last vacuum time is set, then the auto-vac baseline
// time i.e. now is set. If a last vacuum time is set, then it is left as is.
func (s *Store) initVacuumTime() error {
	if s.AutoVacInterval == 0 {
		if err := s.clearKeyTime(baseVacuumTimeKey); err != nil {
			return fmt.Errorf("failed to clear base vacuum time: %s", err)
		}
		if err := s.clearKeyTime(lastVacuumTimeKey); err != nil {
			return fmt.Errorf("failed to clear last vacuum time: %s", err)
		}
		return nil
	}
	if _, err := s.LastVacuumTime(); err != nil {
		return s.setKeyTime(baseVacuumTimeKey, time.Now())
	}
	return nil
}

func (s *Store) setKeyTime(key string, t time.Time) error {
	buf := bytes.NewBuffer(make([]byte, 0, 8))
	if err := binary.Write(buf, binary.LittleEndian, t.UnixNano()); err != nil {
		return err
	}
	return s.boltStore.Set([]byte(key), buf.Bytes())
}

func (s *Store) getKeyTime(key string) (time.Time, error) {
	kt, err := s.boltStore.Get([]byte(key))
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to get key %s: %s", key, err)
	} else if kt == nil {
		return time.Time{}, fmt.Errorf("key %s is nil", key)
	}
	n := int64(binary.LittleEndian.Uint64(kt))
	return time.Unix(0, n), nil
}

func (s *Store) clearKeyTime(key string) error {
	return s.boltStore.Set([]byte(key), nil)
}

// raftConfig returns a new Raft config for the store.
func (s *Store) raftConfig() *raft.Config {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(s.raftID)
	config.ShutdownOnRemove = s.ShutdownOnRemove
	config.LogLevel = s.RaftLogLevel
	if s.SnapshotThreshold != 0 {
		config.SnapshotThreshold = s.SnapshotThreshold
		config.TrailingLogs = s.numTrailingLogs
	}
	if s.SnapshotInterval != 0 {
		config.SnapshotInterval = s.SnapshotInterval
	}
	if s.LeaderLeaseTimeout != 0 {
		config.LeaderLeaseTimeout = s.LeaderLeaseTimeout
	}
	if s.HeartbeatTimeout != 0 {
		config.HeartbeatTimeout = s.HeartbeatTimeout
	}
	if s.ElectionTimeout != 0 {
		config.ElectionTimeout = s.ElectionTimeout
	}
	if s.CommitTimeout != 0 {
		config.CommitTimeout = s.CommitTimeout
	}
	opts := hclog.DefaultOptions
	opts.Name = ""
	opts.Level = s.hcLogLevel()
	config.Logger = hclog.FromStandardLogger(log.New(os.Stderr, "[raft] ", log.LstdFlags), opts)
	return config
}

// waitForLinearizableRead performs the preprocessing needed for a
// linearizable read, or times out. Once this function returns without
// error subsequent reads on the Leader will be linearizable.
func (s *Store) waitForLinearizableRead(currReadTerm uint64, linearizableTimeoutParam int64) error {
	// If linearizable consistency is requested, we will need to check the
	// term when heartbeat processing completes to ensure the Leader didn't
	// change during the processing of a Linearizable read. We also need to
	// be sure that this node -- if Leader -- has actually committed a log
	// in *this* term. Currently the Raft library doesn't help us do this,
	// so we have to do it ourselves, by checking if at least one Strong
	// Read has gone through the Raft log in this term. If it hasn't then
	// we return an error indicating that a Strong Read is needed.
	//
	// See https://groups.google.com/g/raft-dev/c/4QlyV0aptEQ/m/1JxcmSgRAwAJ
	// for an extensive discussion of this logic.
	if currReadTerm != s.strongReadTerm.Load() {
		return ErrStrongReadNeeded
	}

	if s.raft.State() != raft.Leader {
		return ErrNotLeader
	}
	if !s.Ready() {
		return ErrNotReady
	}

	// Implement the technique from the Raft dissertation, section
	// 6.4 "Processing read-only queries more efficiently".
	readIndex := s.raft.CommitIndex()
	if err := s.VerifyLeader(); err != nil {
		return err
	}
	if s.raft.CurrentTerm() != currReadTerm {
		return ErrStaleRead
	}
	lt := time.Duration(linearizableTimeoutParam)
	if lt == 0 {
		lt = linearizableTimeout
	}

	// Now, wait for it.
	ch := s.fsmTarget.Subscribe(readIndex)
	select {
	case <-ch:
		return nil
	case <-time.After(lt):
		return fmt.Errorf("index %d: %w", readIndex, ErrWaitForFSMTimeout)
	}
}

func (s *Store) isStaleRead(freshness int64, strict bool) bool {
	if s.raft.State() == raft.Leader {
		return false
	}
	return IsStaleRead(
		s.raft.LastContact(),
		s.raftTn.LastAppendEntriesRxTime(),
		s.raft.AppliedIndex(),
		s.raftTn.LeaderCommitIndex(),
		s.fsmUpdateTime.Load(),
		freshness,
		strict)
}

type fsmQueryResponse struct {
	rows  []*proto.QueryRows
	error error
}

type fsmExecuteQueryResponse struct {
	results []*proto.ExecuteQueryResponse
	error   error
}

type fsmGenericResponse struct {
	error error
}

// fsmApply applies a Raft log entry to the database.
func (s *Store) fsmApply(l *raft.Log) (e any) {
	startT := time.Now()
	defer func() {
		s.fsmIdx.Store(l.Index)
		s.fsmTarget.Signal(l.Index)
		s.fsmTerm.Store(l.Term)
		s.fsmUpdateTime.Store(time.Now())
		s.appendedAtTime.Store(l.AppendedAt)
		stats.Get(fsmApplyDuration).(*expvar.Int).Set(time.Since(startT).Microseconds())
	}()

	if s.firstLogAppliedT.IsZero() {
		s.firstLogAppliedT = time.Now()
		s.logger.Printf("first log applied since node %s started, log at index %d", s.raftID, l.Index)
	}

	cmd, mutated, r, err := func() (*proto.Command, bool, any, error) {
		// CDC enabled? Prime collection of events.
		if s.cdcCollator != nil {
			s.cdcCollator.Reset()
			defer func() {
				if events := s.cdcCollator.Events(); len(events) > 0 {
					s.cdcOutCh <- &proto.CDCIndexedEventGroup{
						Index:           l.Index,
						Events:          events,
						CommitTimestamp: time.Now().UnixMilli(),
					}
				}
			}()
		}
		return s.cmdProc.Process(l.Data, s.db)
	}()
	if err != nil {
		s.logger.Fatalf("fatal error applying command at index %d - aborting to prevent divergence between nodes: %s", l.Index, err)
	}

	if mutated {
		s.dbAppliedIdx.Store(l.Index)
		s.appliedTarget.Signal(l.Index)
	}
	switch cmd.Type {
	case proto.Command_COMMAND_TYPE_NOOP:
		s.numNoops.Add(1)
	case proto.Command_COMMAND_TYPE_LOAD:
		// Swapping in a new database invalidates any existing snapshot.
		if err := s.snapshotStore.SetDueNext(snapshot.Full); err != nil {
			s.logger.Fatalf("failed to set full snapshot needed: %s", err)
		}
	}
	return r
}

// fsmSnapshot returns a snapshot of the database.
//
// Hashicorp Raft guarantees that this function will not be called concurrently
// with Apply, as it states Apply() and Snapshot() are always called from the same
// thread.
func (s *Store) fsmSnapshot() (fSnap raft.FSMSnapshot, retErr error) {
	if !s.open.Is() {
		return nil, ErrNotOpen
	}

	syncStartTime := time.Now()
	if _, _, _, err := s.snapshotSync.Sync(time.Second); err != nil {
		return nil, err
	}
	recordDuration(snapshotSyncDuration, syncStartTime)

	if err := s.snapshotCAS.Begin("snapshot"); err != nil {
		return nil, err
	}
	defer s.snapshotCAS.End()

	// We want to guarantee that any snapshot results in a fully-sync'ed to disk
	// SQLite database. This allows us to assume that the database file on disk is
	// always consistent once a snapshot has been taken successfully. However,
	// we don't want to leave the database in FULL synchronous mode permanently,
	// as write performance will suffer, so be sure to turn off again after the snapshot.
	if err := s.db.SetSynchronousMode(sql.SynchronousFull); err != nil {
		return nil, fmt.Errorf("failed to set synchronous mode to FULL for snapshot: %w", err)
	}
	defer func() {
		if err := s.db.SetSynchronousMode(sql.SynchronousOff); err != nil {
			s.logger.Fatalf("failed to set synchronous mode to OFF after snapshot: %s", err.Error())
		}
	}()

	// A database file modified outside the control of the Store can only be
	// captured by a full snapshot, so tell the Snapshot Store one is needed.
	// Modifying the database outside of rqlite's control is not officially
	// supported, but the system attempts to handle that case anyway. It remembers
	// this until a snapshot is actually stored. This must happen here because the
	// modification can only be detected once: this function records the file's
	// latest modified time on the way out, whether it succeeds or not.
	if s.dbModified() {
		if err := s.snapshotStore.SetDueNext(snapshot.Full); err != nil {
			return nil, err
		}
	}

	startT := time.Now()
	defer func() {
		if retErr != nil && retErr != ErrNoWALToSnapshot {
			stats.Add(numSnapshotsFailed, 1)
		}
		lt, err := s.db.DBLastModified()
		if err != nil {
			s.logger.Printf("failed to get last modified time: %s", err)
			s.snapshotStore.SetDueNext(snapshot.Full)
		} else {
			s.dbModifiedTime.Store(lt)
		}
	}()

	// Automatic VACUUM needed? This is deliberately done in the context of a Snapshot
	// as it guarantees that the database is not being written to.
	if avn, err := s.autoVacNeeded(time.Now()); err != nil {
		return nil, err
	} else if avn {
		if err := s.doAutoVac(); err != nil {
			return nil, err
		}
	}

	dueNext, err := s.snapshotStore.DueNext()
	if err != nil {
		return nil, err
	}
	defer func() {
		s.numSnapshots.Add(1)
	}()

	var fsmSnapshot raft.FSMSnapshot
	finalizer := func(sink raft.SnapshotSink) error {
		index, term, err := snapshot.SinkIndexTerm(sink)
		if err != nil {
			return err
		}
		return s.createSnapshotFingerprint(index, term)
	}
	if dueNext.IsFull() {
		// We need to start the snapshotting process over again, starting with a full copy of the SQLite
		// database. This happens when a node is snapshotting for the very first time, or in certain
		// crash scenarios where we've truncated the WAL into the database, but haven't successfully
		// completed a snapshot, so the database is modified but the WAL is not present to be snapshotted.
		//
		// A failed FULL snapshot is always retryable, since we're looking to capture
		// the entire database. So return the error and Raft will retry.
		//
		// A full snapshot is a new baseline, so nothing which describes the database
		// in terms of earlier snapshots can be allowed to outlive it. In particular any
		// WAL left staged by an earlier failed incremental snapshot must never be
		// packaged on top of it.
		if err := s.discardSnapshotBaseline(); err != nil {
			return nil, err
		}
		if meta, _, err := s.checkpointer.Checkpoint(nil, truncateTimeout); err != nil {
			return nil, fmt.Errorf("checkpoint failed during full snapshot: %w", err)
		} else if !meta.Success() {
			s.numFullSnapshotsMetaFail.Add(1)
			return nil, fmt.Errorf("checkpoint did not succeed during full snapshot")
		}
		streamer, err := snapshot.NewSnapshotStreamer(s.db.Path())
		if err != nil {
			return nil, err
		}
		if err := streamer.Open(); err != nil {
			return nil, err
		}
		fsmSnapshot = snapshot.NewStateReader(streamer)
		stats.Add(numSnapshotsFull, 1)
		s.numFullSnapshots++
	} else {
		if !fsutil.PathExistsWithData(s.walPath) {
			// No WAL data available. This can happen when the Raft log contains only
			// entries that don't modify the database (e.g. cluster membership changes).
			// Return an error so Raft knows there is nothing to snapshot.
			return nil, ErrNoWALToSnapshot
		}

		// Write the compacted WAL to the WAL staging directory. The Snapshotting process
		// will atomically move this entire directory. If it fails to do so, then this WAL
		// file will be packaged as part of the next Snapshot and the next WAL file. If the
		// staging directory is moved, but the snapshotting later errors, then FullNeeded
		// will be set because we've "lost" a WAL file. If the staging directory is moved,
		// but the system then crashes, then the lack of the clean_snapshot flag will force
		// a full restore from the Snapshot Store -- which will allow the next snapshot to
		// be incremental.
		if err := fsutil.EnsureDirExists(s.walStagingDir); err != nil {
			return nil, err
		}
		sd := snapshot.NewStagingDir(s.walStagingDir)
		walWriter, _, err := sd.CreateWAL()
		if err != nil {
			return nil, err
		}
		defer walWriter.Cancel() // Noop if already closed, but ensures cleanup on error paths.

		if meta, _, err := s.checkpointer.Checkpoint(walWriter, truncateTimeout); err != nil {
			var re sql.RetryableError
			if errors.As(err, &re) && !re.Retryable() {
				// A non-retryable error at this point means the underlying system is in a state
				// that further incremental snapshots won't handle. We could revert to full but
				// a non-retryable error shouldn't actually happen. Something bad has gone wrong.
				walWriter.Cancel()
				s.logger.Fatalf("failed to checkpoint and truncate database for incremental snapshot: %s (meta: %s)",
					err.Error(), meta)
			}
			s.numIncSnapshotsRetryable.Add(1)
			return nil, err
		}
		s.numIncSnapshots.Add(1)

		// Now that the database has been truncated successfully, the WAL file in the Staging directory
		// should be marked valid. If we crash here, on restart we delete the Staging directory, but since
		// the Snapshot didn't get to complete, the database fingerprint will not be updated, so on
		// restart the database will be replaced by that in the Snapshot. But by marking the WAL file
		// as valid, if the snapshotting process errors later (Persist fails for example), we can
		// continue to use the compacted WAL file in the Staging directory for the next snapshot attempt,
		// which will be faster than performing a full snapshot. All this means that we avoid breaking the
		// series of incremental snapshots. The next Snapshot will comprise two WAL files in that case.
		if err := walWriter.Close(); err != nil {
			// Failing to close the staged WAL would break the chain of incrementals. Fall back to full.
			if err := s.snapshotStore.SetDueNext(snapshot.Full); err != nil {
				s.logger.Fatalf("failed to set full needed after WAL writer close failure: %s", err)
			}
			return nil, err
		}

		// When it comes to incremental snapshotting of WAL files, we pass the WAL directory path to the
		// Snapshot Store indirectly via the header. The Snapshotting system knows to check for this. It
		// will atomically move the directory into the snapshot directory and process the WAL files.
		streamer, err := snapshot.NewSnapshotPathStreamer(sd.Path())
		if err != nil {
			return nil, err
		}
		fsmSnapshot = snapshot.NewStateReader(streamer)
		stats.Add(numSnapshotsIncremental, 1)
	}

	stats.Add(numSnapshots, 1)
	dur := time.Since(startT)
	stats.Get(snapshotCreateDuration).(*expvar.Int).Set(dur.Milliseconds())
	fs := FSMSnapshot{
		Type:        dueNext,
		FSMSnapshot: fsmSnapshot,
		Finalizer:   finalizer,
		OnRelease: func(invoked, succeeded bool) {
			if !invoked {
				s.logger.Printf("persisting %s snapshot was not invoked on node ID %s", dueNext, s.raftID)
				// The WAL staging directory, if it has anything, will not have changed, so the WAL files
				// will be ready for packaging with the next snapshot. This means we can avoid performing
				// a full snapshot.
			} else if !succeeded {
				s.logger.Printf("persisting %s snapshot did not succeed on node ID %s", dueNext, s.raftID)
				// In this situation the snapshot was processed, but the processing did not succeed.
				// If this happened while handling a full snapshot, then the system will automatically
				// try a full snapshot next time round. If, instead, this happened while processing an
				// incremental snapshot, then it depends on whether the WAL Staging directory is still
				// around. If it is, we don't have a broken series of WALs and we can retry an incremental
				// again next time. Otherwise the chain has been broken and we must fall back to full.
				if !fsutil.DirExists(s.walStagingDir) {
					if err := s.snapshotStore.SetDueNext(snapshot.Full); err != nil {
						s.logger.Fatalf("failed to set full needed after snapshot processing failure: %s", err)
					}
				}
			}
		},
	}
	if dueNext.IsFull() || s.logIncremental() {
		s.logger.Printf("%s snapshot created in %s on node ID %s", dueNext, dur, s.raftID)
		fs.logger = s.logger
	}
	return &fs, nil
}

// fsmRestore restores the node to a previous state. The Hashicorp docs state this
// will not be called concurrently with Apply(), so synchronization with Execute()
// is not necessary.
func (s *Store) fsmRestore(rc io.ReadCloser) (retErr error) {
	hardExitRequired := false

	defer func() {
		if retErr != nil {
			stats.Add(numRestoresFailed, 1)
			if hardExitRequired {
				s.logger.Fatalf("restore failed post database swap, aborting: %s", retErr)
			}
		}
	}()
	s.logger.Printf("initiating node restore on node ID %s", s.raftID)
	startT := time.Now()

	// Create a scratch file path, then extract the database from the
	// protobuf-framed snapshot stream into it.
	tmpFile, err := createTemp(s.dbDir, restoreScratchPattern)
	if err != nil {
		return fmt.Errorf("error creating temporary file for restore operation: %v", err)
	}
	tmpPath := tmpFile.Name()
	tmpFile.Close()
	defer fsutil.Remove(tmpPath)

	if _, err := snapshot.Restore(rc, tmpPath); err != nil {
		rc.Close()
		return fmt.Errorf("error restoring database from snapshot: %v", err)
	}

	// The snapshot stream is now fully drained into tmpPath, so close the reader
	// immediately. Do this so we're not holding onto the underlying LockingStreamer
	// while we calculate fingerprint (which can take measurable time for large databases).
	if err := rc.Close(); err != nil {
		s.logger.Printf("error closing snapshot reader after restore: %s", err)
	}

	// Take conservative approach and assume that everything has changed, so update
	// the indexes. It is possible that dbAppliedIdx is now ahead of some other nodes'
	// same value, since the last index is not necessarily a database-changing index,
	// but that is OK. Worst that can happen is that anything paying attention to the
	// index might consider the database to be changed when it is not, *logically* speaking.
	li, tm, err := snapshot.StreamerIndexTerm(rc)
	if err != nil {
		return fmt.Errorf("failed to get streamed snapshot index and term: %s", err)
	}

	// Any existing SQLite file is about to be invalid, so mark that we can't
	// fast-restart with it. Any WAL left staged by an earlier failed incremental
	// snapshot was made from that file too, and must never be packaged on top
	// of the database being installed.
	if err := s.discardSnapshotBaseline(); err != nil {
		return err
	}

	// We're about to enter a point of no return. We're going to swap in the incoming
	// database with the one on disk. If an error is encountered after swapping, and we
	// simply returned that error to the Raft subsystem, Raft would consider the
	// Restore as FAILED, but the database on disk would be wrong. We could attempt
	// to reverse the swap, but a simpler, easier to ensure it's correct, solution
	// is to just exit hard and let the node restart. It will then do a full restore
	// from Raft.
	//
	// Doing it like this protects against future changes in the code by catching the
	// error in the defer handler.
	hardExitRequired = true

	if err := s.db.Swap(tmpPath); err != nil {
		return fmt.Errorf("error swapping database file: %v", err)
	}
	s.logger.Printf("successfully opened database at %s due to restore", s.db.Path())

	// Installed SQLite database is safe for fast restarts again. It is fingerprinted
	// against the very index and term the node is adopting here, so that a restart
	// can tell that the two still correspond to one another.
	if err := s.createSnapshotFingerprint(li, tm); err != nil {
		return fmt.Errorf("failed to create snapshot fingerprint post restore: %s", err)
	}

	s.fsmIdx.Store(li)
	s.fsmTarget.Signal(li)
	s.fsmTerm.Store(tm)
	s.dbAppliedIdx.Store(li)
	s.appliedTarget.Signal(li)
	s.dbModifiedTime.Store(time.Now())

	stats.Add(numRestores, 1)
	s.logger.Printf("node restored in %s", time.Since(startT))
	return nil
}

// ForceSnapshotRestore forces the Store to restore its state from the Snapshot
// Store on startup. Store must be closed before calling. Mostly useful for testing.
func (s *Store) ForceSnapshotRestore() error {
	if s.open.Is() {
		return ErrOpen
	}

	return fsutil.Remove(s.cleanSnapshotPath)
}

// RegisterObserver registers an observer of Raft events
func (s *Store) RegisterObserver(o *raft.Observer) {
	s.raft.RegisterObserver(o)
}

// DeregisterObserver deregisters an observer of Raft events
func (s *Store) DeregisterObserver(o *raft.Observer) {
	s.raft.DeregisterObserver(o)
}

// RegisterLeaderChange registers the given channel which will
// receive a boolean when the leader changes. The boolean
// indicates whether this node is the new leader or not.
func (s *Store) RegisterLeaderChange(c chan<- bool) {
	s.leaderObserversMu.Lock()
	defer s.leaderObserversMu.Unlock()
	s.leaderObservers = append(s.leaderObservers, c)
}

func (s *Store) observe() (closeCh, doneCh chan struct{}) {
	closeCh = make(chan struct{})
	doneCh = make(chan struct{})

	go func() {
		defer close(doneCh)
		for {
			select {
			case o := <-s.observerChan:
				switch signal := o.Data.(type) {
				case raft.FailedHeartbeatObservation:
					stats.Add(failedHeartbeatObserved, 1)

					nodes, err := s.Nodes()
					if err != nil {
						s.logger.Printf("failed to get nodes configuration during reap check: %s", err.Error())
						break
					}
					servers := Servers(nodes)
					id := string(signal.PeerID)
					dur := time.Since(signal.LastContact)

					isReadReplica, found := servers.IsReadReplica(id)
					if !found {
						s.logger.Printf("node %s (failing heartbeat) is not present in configuration", id)
						break
					}

					if (isReadReplica && s.ReapReadOnlyTimeout > 0 && dur > s.ReapReadOnlyTimeout) ||
						(!isReadReplica && s.ReapTimeout > 0 && dur > s.ReapTimeout) {
						pn := "voting node"
						if isReadReplica {
							pn = "non-voting node"
						}
						if err := s.remove(id); err != nil {
							stats.Add(nodesReapedFailed, 1)
							s.logger.Printf("failed to reap %s %s: %s", pn, id, err.Error())
						} else {
							stats.Add(nodesReapedOK, 1)
							s.logger.Printf("successfully reaped %s %s", pn, id)
						}
					}
				case raft.LeaderObservation:
					s.leaderObserversMu.RLock()
					// check if this node is the leader
					isLeader := signal.LeaderID == raft.ServerID(s.raftID)
					for i := range s.leaderObservers {
						select {
						case s.leaderObservers[i] <- isLeader:
							stats.Add(leaderChangesObserved, 1)
						default:
							stats.Add(leaderChangesDropped, 1)
						}
					}
					s.leaderObserversMu.RUnlock()
					s.selfLeaderChange(isLeader)
					if isLeader {
						s.logger.Printf("this node (ID=%s, addr=%s) is now Leader", s.raftID, s.raftTn.LocalAddr())
					} else {
						if signal.LeaderID == "" {
							s.logger.Printf("Leader is now unknown")
						} else {
							s.logger.Printf("node %s at %s is now Leader", signal.LeaderID, signal.LeaderAddr)
						}
					}
				}

			case <-closeCh:
				return
			}
		}
	}()
	return closeCh, doneCh
}

// Optimize updates query planner statistics for tables recommended by SQLite
// and returns the number of tables analyzed, or zero if none needed analysis.
// The leader replicates the analysis through Raft so every node analyzes the
// same tables at the same log index. The limit is the approximate number of
// entries to scan per index. Zero requests a full scan of each selected index.
func (s *Store) Optimize(limit int64) (int, error) {
	if !s.open.Is() {
		return 0, ErrNotOpen
	}
	if !s.IsLeader() {
		return 0, ErrNotLeader
	}
	if !s.Ready() {
		return 0, ErrNotReady
	}
	// Check SQLite's range before converting to int on 32-bit platforms.
	if limit < 0 || limit > math.MaxInt32 {
		return 0, fmt.Errorf("%w: %d", ErrInvalidAnalyzeLimit, limit)
	}
	return s.optimize(int(limit))
}

// Snapshot performs a snapshot, leaving n trailing logs behind. If n
// is greater than zero, that many logs are left in the log after
// snapshotting. If n is zero, then the number set at Store creation is used.
// Finally, once this function returns, the trailing log configuration value
// is reset to the value set at Store creation.
func (s *Store) Snapshot(n uint64) (retError error) {
	s.userSnapshotMu.Lock()
	defer s.userSnapshotMu.Unlock()

	defer func() {
		if retError != nil && retError != ErrNothingNewToSnapshot && retError != ErrNoWALToSnapshot {
			stats.Add(numUserSnapshotsFailed, 1)
			s.logger.Printf("failed to generate application-level snapshot: %s", retError.Error())
		}
	}()

	if n > 0 {
		cfg := s.raft.ReloadableConfig()
		defer func() {
			cfg.TrailingLogs = s.numTrailingLogs
			if err := s.raft.ReloadConfig(cfg); err != nil {
				s.logger.Printf("failed to reload Raft config: %s", err.Error())
			}
		}()
		cfg.TrailingLogs = n
		if err := s.raft.ReloadConfig(cfg); err != nil {
			return fmt.Errorf("failed to reload Raft config: %s", err.Error())
		}
	}
	if err := s.raft.Snapshot().Error(); err != nil {
		if strings.Contains(err.Error(), ErrLoadInProgress.Error()) {
			return ErrLoadInProgress
		} else if strings.Contains(err.Error(), ErrNoWALToSnapshot.Error()) {
			return ErrNoWALToSnapshot
		} else if err == raft.ErrNothingNewToSnapshot {
			return ErrNothingNewToSnapshot
		}
		return err
	}
	stats.Add(numUserSnapshots, 1)
	return nil
}

// Reap reaps old snapshots, returning the number of snapshots reaped
// and WAL files checkpointed.
func (s *Store) Reap() (int, int, error) {
	return s.snapshotStore.Reap()
}

// runWALSnapshotting runs the periodic check to see if a snapshot should be
// triggered due to WAL size.
func (s *Store) runWALSnapshotting() (closeCh, doneCh chan struct{}) {
	closeCh = make(chan struct{})
	doneCh = make(chan struct{})
	ticker := time.NewTicker(time.Hour) // Just need an initialized ticker to start with.
	ticker.Stop()
	if s.SnapshotInterval > 0 && s.SnapshotThresholdWALSize > 0 {
		ticker.Reset(random.Jitter(s.SnapshotInterval))
	}

	go func() {
		defer close(doneCh)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sz, err := fsutil.FileSizeExists(s.walPath)
				if err != nil {
					s.logger.Printf("failed to check WAL size: %s", err.Error())
					continue
				}
				if uint64(sz) >= s.SnapshotThresholdWALSize {
					if err := s.Snapshot(0); err != nil {
						stats.Add(numWALSnapshotsFailed, 1)
						s.logger.Printf("failed to snapshot due to WAL threshold: %s", err.Error())
						continue
					}
					stats.Add(numWALSnapshots, 1)
				}
			case <-closeCh:
				return
			}
		}
	}()
	return closeCh, doneCh
}

// runAutoOptimize periodically checks whether SQLite recommends analyzing
// any tables. Only the leader chooses the tables, so every node updates its
// planner statistics at the same point in the Raft log.
func (s *Store) runAutoOptimize() (closeCh, doneCh chan struct{}) {
	closeCh = make(chan struct{})
	doneCh = make(chan struct{})
	ticker := time.NewTicker(s.AutoOptimizeInterval)
	go func() {
		defer close(doneCh)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if !s.IsLeader() || !s.Ready() {
					continue
				}
				start := time.Now()
				n, err := s.optimize(DefaultAnalyzeLimit)
				if err != nil {
					stats.Add(numAutoOptimizesFailed, 1)
					s.logger.Printf("failed to auto-optimize database: %s", err)
				} else if n > 0 {
					s.logger.Printf("analyzed %d tables in %s", n, time.Since(start))
					recordDuration(autoOptimizeDuration, start)
					stats.Add(numAutoOptimizes, 1)
				}
			case <-closeCh:
				return
			}
		}
	}()
	return closeCh, doneCh
}

// selfLeaderChange is called when this node detects that its leadership
// status has changed.
func (s *Store) selfLeaderChange(leader bool) {
	if s.restorePath != "" {
		defer func() {
			// Whatever happens, this is a one-shot attempt to perform a restore
			err := fsutil.Remove(s.restorePath)
			if err != nil {
				s.logger.Printf("failed to remove restore path after restore %s: %s",
					s.restorePath, err.Error())
			}
			s.restorePath = ""
			close(s.restoreDoneCh)
		}()

		if !leader {
			s.logger.Printf("different node became leader, not performing auto-restore")
			stats.Add(numAutoRestoresSkipped, 1)
		} else {
			s.logger.Printf("this node is now leader, auto-restoring from %s", s.restorePath)
			if err := s.installRestore(); err != nil {
				s.logger.Printf("failed to auto-restore from %s: %s", s.restorePath, err.Error())
				stats.Add(numAutoRestoresFailed, 1)
				return
			}
			stats.Add(numAutoRestores, 1)
			s.logger.Printf("node auto-restored successfully from %s", s.restorePath)
		}
	}
}

// discardSnapshotBaseline removes everything on disk which describes the SQLite
// database in terms of the snapshots in the Snapshot Store: the clean-snapshot
// marker file, and any WAL files staged for the next incremental snapshot. It
// must be called before a new full image of the database becomes the baseline,
// whether that image is captured by a full snapshot or installed by a restore.
func (s *Store) discardSnapshotBaseline() error {
	if err := fsutil.Remove(s.cleanSnapshotPath); err != nil {
		return fmt.Errorf("failed to remove clean snapshot file: %w", err)
	}
	if err := fsutil.RemoveAll(s.walStagingDir); err != nil {
		return fmt.Errorf("failed to remove WAL staging directory: %w", err)
	}
	return nil
}

// createSnapshotFingerprint writes the clean-snapshot marker file, recording the
// state of the SQLite file on disk along with the index and term of the snapshot
// that file corresponds to.
func (s *Store) createSnapshotFingerprint(index, term uint64) error {
	tmpFP := s.cleanSnapshotPath + ".tmp"
	defer fsutil.Remove(tmpFP)
	mt, err := s.db.DBLastModified()
	if err != nil {
		return fmt.Errorf("failed to get last modified time for snapshot finalizer: %s", err)
	}
	sz, err := s.db.FileSize()
	if err != nil {
		return fmt.Errorf("failed to get database file size for snapshot finalizer: %s", err)
	}

	sum, dur, err := rsum.CRC32WithTiming(s.dbPath)
	if err != nil {
		return fmt.Errorf("failed to compute CRC32 for snapshot finalizer: %s", err)
	}
	stats.Get(snapshotCRC32CreateDuration).(*expvar.Int).Set(dur.Milliseconds())

	fp := &FileFingerprint{
		ModTime: mt,
		Size:    sz,
		Index:   index,
		Term:    term,
		CRC32:   sum,
	}
	if err := fp.WriteToFile(tmpFP); err != nil {
		return fmt.Errorf("failed to write snapshot fingerprint to temp file: %s", err)
	}
	return fsutil.Rename(tmpFP, s.cleanSnapshotPath)
}

func (s *Store) installRestore() error {
	f, err := os.Open(s.restorePath)
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	lr := &proto.LoadRequest{
		Data: b,
	}
	return s.load(lr)
}

// tryCompress attempts to compress the given command. If the command is
// successfully compressed, the compressed byte slice is returned, along with
// a boolean true. If the command cannot be compressed, the uncompressed byte
// slice is returned, along with a boolean false. The stats are updated
// accordingly.
func (s *Store) tryCompress(rq command.Requester) ([]byte, bool, error) {
	b, compressed, err := s.reqMarshaller.Marshal(rq)
	if err != nil {
		return nil, false, err
	}
	if compressed {
		stats.Add(numCompressedCommands, 1)
	} else {
		stats.Add(numUncompressedCommands, 1)
	}
	return b, compressed, nil
}

// autoVacNeeded returns true if an automatic VACUUM is needed.
func (s *Store) autoVacNeeded(t time.Time) (bool, error) {
	if s.AutoVacInterval == 0 {
		return false, nil
	}
	vt, err := s.LastVacuumTime()
	if err == nil {
		return t.Sub(vt) > s.AutoVacInterval, nil
	}
	// OK, check if we have a base time from which we can start.
	bt, err := s.getKeyTime(baseVacuumTimeKey)
	if err != nil {
		return false, err
	}
	return t.Sub(bt) > s.AutoVacInterval, nil
}

func (s *Store) doAutoVac() error {
	vacStart := time.Now()
	if err := s.Vacuum(); err != nil {
		stats.Add(numAutoVacuumsFailed, 1)
		return err
	}
	s.logger.Printf("database vacuumed in %s", time.Since(vacStart))
	recordDuration(autoVacuumDuration, vacStart)
	stats.Add(numAutoVacuums, 1)
	s.numAutoVacuums++
	return s.setKeyTime(lastVacuumTimeKey, time.Now())
}

// optimize replicates SQLite's recommended analysis and returns the number of tables analyzed.
func (s *Store) optimize(limit int) (int, error) {
	analysis, err := s.db.AnalyzeStatements(limit)
	if err != nil {
		return 0, err
	}
	if len(analysis) == 0 {
		return 0, nil
	}

	// Apply the limit and the ANALYZE statements on the same write connection on each node.
	stmts := make([]*proto.Statement, len(analysis))
	for i, stmt := range analysis {
		stmts[i] = &proto.Statement{Sql: stmt}
	}
	results, _, err := s.Execute(context.Background(), &proto.ExecuteRequest{
		Request: &proto.Request{Statements: stmts, Transaction: true},
	})
	if err != nil {
		return 0, err
	}
	for _, result := range results {
		if msg := result.GetE().GetError(); msg != "" {
			return 0, errors.New(msg)
		}
	}
	// The first statement sets the analysis limit.
	return len(analysis) - 1, nil
}

// resolveAutoLevel maps AUTO read consistency level to the right level. If the level is not
// AUTO then the level is returned unchanged.
func (s *Store) resolveAutoLevel(lvl proto.ConsistencyLevel) (proto.ConsistencyLevel, error) {
	if lvl != proto.ConsistencyLevel_AUTO {
		return lvl, nil
	}
	isVoter, err := s.IsVoter()
	if err != nil {
		return proto.ConsistencyLevel_AUTO, err
	}

	if isVoter {
		return proto.ConsistencyLevel_WEAK, nil
	}
	return proto.ConsistencyLevel_NONE, nil
}

// dbModified returns true if the database appears to have been modified
// outside of the control of the Store.
func (s *Store) dbModified() bool {
	lt, err := s.db.DBLastModified()
	return err != nil || (!s.dbModifiedTime.IsZero() && lt.After(s.dbModifiedTime.Load()))
}

func (s *Store) hcLogLevel() hclog.Level {
	return hclog.LevelFromString(s.RaftLogLevel)
}

func (s *Store) logIncremental() bool {
	return s.hcLogLevel() < hclog.Warn
}

func (s *Store) logBackup() bool {
	return s.hcLogLevel() < hclog.Warn
}

func raftLogInfoMessage(sz int64, fi, li uint64) string {
	if sz == 0 {
		return "raft log is 0 bytes at open, no entries present"
	}
	hSz := humanize.Bytes(uint64(sz))
	return fmt.Sprintf("raft log is %s, first index is %d, last index is %d", hSz, fi, li)
}

// createDBOnDisk opens an on-disk database file at the configured path
// for the store. The WAL-specific files are always removed as there is
// no guarantee they are consistent with the main database file. If remove
// is true, all existing database files at that path are removed first.
func createDBOnDisk(path string, cfg *sql.Config, remove bool) (*sql.SwappableDB, error) {
	if remove {
		if err := sql.RemoveFiles(path); err != nil {
			return nil, err
		}
	} else {
		if err := sql.RemoveWALFiles(path); err != nil {
			return nil, err
		}
	}
	return sql.OpenSwappable(path, cfg)
}

func createTemp(dir, pattern string) (*os.File, error) {
	fd, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(fd.Name(), 0644); err != nil {
		fd.Close()
		fsutil.Remove(fd.Name())
		return nil, err
	}
	return fd, nil
}

// prettyVoter converts bool to "voter" or "non-voter"
func prettyVoter(v bool) string {
	if v {
		return "voter"
	}
	return "non-voter"
}

func resolvableAddress(addr string) (string, error) {
	h, _, err := net.SplitHostPort(addr)
	if err != nil {
		// Just try the given address directly.
		h = addr
	}
	_, err = net.LookupHost(h)
	return h, err
}

func friendlyBytes(n uint64) string {
	return humanize.Bytes(n)
}
