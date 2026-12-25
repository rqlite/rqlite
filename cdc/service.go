// Package cdc implements Change Data Capture for rqlite. It captures row-level
// changes as they are applied to SQLite and streams them, as JSON over HTTP,
// to a webhook with at-least-once delivery. See DESIGN.md for the rationale.
//
// Every node runs the service and every node records its own changes, but
// only the leader transmits them. The diagram shows a single node, with
// channels drawn in square brackets.
//
//	                  +---------------------+
//	                  | SQLite commit hooks |    every node, during Raft apply
//	                  +----------+----------+
//	                             |  change events, each tagged with the
//	                             |  Raft index of the command that made them
//	                             v
//	                     [ event channel ]       buffered; written by the store
//	                             |
//	                             v
//	                    +---------v-----------+
//	               flush| Batcher             |  in-memory
//	+-------------+     |  [ input channel ]  |  buffered; one event group per write
//	| Snapshotter |---->|        |            |
//	+-------------+     |        v            |
//	 log truncation     |    group by count   |
//	 waits for flush    |    or by time       |
//	                    |        |            |
//	                    |        v            |
//	                    |  [ batch channel ]  |  one complete batch at a time
//	                    +---------+-----------+
//	                             |  JSON-encode, then compress
//	                             v
//	                    +---------v-----------+
//	                    | FIFO                |  persistent
//	                    | [ enqueue channel ] |  buffered
//	                    |        |            |
//	                    |        v            |
//	                    |    BoltDB file      |  one entry per batch, keyed by Raft
//	                    |        |            |  index; pruned only up to the high
//	                    |        v            |  watermark (HWM)
//	                    |  [ output channel ] |  unbuffered; reading does not delete
//	                    +--+---------+---+----+
//	                       |         ^   ^
//	 leader only           |         |   | prune
//	                       v         |   |      +----------+
//	+---------+       +--------+     |   +------| Follower |<--- HWM broadcast
//	| Webhook |<------| Sender |     |          +----------+     from the leader
//	+---------+       +----+---+     |
//	 retried until         |         | prune
//	 sent, or dropped;     |         |
//	 then advances HWM     |         |
//	              +--------+---------+--+
//	              |   HWM Broadcaster   |----> HWM to all voters, on a timer
//	              +---------------------+
//
// Changes flow top to bottom. Commit hooks fire during Raft apply, so every
// change carries the Raft index of the command that produced it. That index
// orders changes across the cluster and is what consumers deduplicate on.
//
// The batcher is a short in-memory stage that amortizes BoltDB writes. Because
// its contents would be lost on a crash, the store flushes it before any Raft
// log truncation, so a change can never vanish from both the log and the FIFO.
//
// The FIFO is the durable heart of the system and is deliberately independent
// of the Raft log, so a slow webhook never blocks snapshotting. Reading from
// it does not delete; entries are removed only when the high watermark passes
// them.
//
// On the leader, the sender drains the FIFO to the webhook, retrying per the
// configured policy, and advances the high watermark after each batch whether
// it was sent or finally dropped. The broadcaster periodically pushes that
// watermark to every voter and prunes the local FIFO. Followers do nothing but
// receive the watermark and prune, so a follower promoted to leader resumes
// from the first undelivered batch. The watermark can lag across a leadership
// change, which is where duplicates come from.
package cdc

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cdcjson "github.com/rqlite/rqlite/v10/cdc/json"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/internal/fsutil"
	"github.com/rqlite/rqlite/v10/internal/rarchive/flate"
	"github.com/rqlite/rqlite/v10/internal/rsync"
	"github.com/rqlite/rqlite/v10/metrics"
	"github.com/rqlite/rqlite/v10/queue"
)

const (
	cdcDB         = "fifo.db"
	leaderChanLen = 5 // Support any fast back-to-back leadership changes.

	retryForever = -1

	// shutdownFlushTimeout bounds how long Stop waits for the final batch
	// of events to be persisted to the FIFO.
	shutdownFlushTimeout = 10 * time.Second
)

var (
	stats = metrics.NewMap("cdc.service")

	numDroppedFailedToSend = stats.Counter("dropped_failed_to_send", metrics.Count, "CDC batches dropped after exhausting delivery retries.")
	numRetries             = stats.Counter("retries", metrics.Count, "CDC delivery retries scheduled.")
	numEventsTxOK          = stats.Counter("num_events_tx_ok", metrics.Count, "CDC batches successfully delivered to the sink.")
	numEventTxFailed       = stats.Counter("num_events_tx_failed", metrics.Count, "Failed attempts to deliver a CDC batch.")
	numBytesTx             = stats.Counter("num_bytes_tx", metrics.Bytes, "Uncompressed bytes submitted to the CDC sink, including retries.")
	numSnapshotSync        = stats.Counter("snapshot_sync", metrics.Count, "Requests to flush CDC batches before a snapshot.")
	numBatcherWrites       = stats.Counter("batcher_writes", metrics.Count, "Event groups written to the CDC batcher.")
	numBatcherEventsWrite  = stats.Counter("batcher_events_write", metrics.Count, "Individual events written to the CDC batcher.")
	numBatcherReads        = stats.Counter("batcher_reads", metrics.Count, "Batches read from the CDC batcher.")
	numBatcherWriteIgnored = stats.Counter("batcher_write_ignored", metrics.Count, "Event groups skipped because the high watermark had advanced.")
	numFIFOEnqueueIgnored  = stats.Counter("fifo_enqueue_ignored", metrics.Count, "Batches skipped because their index was already enqueued.")
	numHWMIgnored          = stats.Counter("hwm_ignored", metrics.Count, "Batches read from the FIFO and skipped at or below the high watermark.")
	fifoSize               = stats.Gauge("fifo_size", metrics.Count, "Batches currently in the persistent FIFO.")
)

// ResetStats resets the expvar stats for this module. Mostly for test purposes.
func ResetStats() {
	stats.Reset()
}

// Cluster is an interface that defines methods for cluster management and communication.
type Cluster interface {
	// RegisterLeaderChange registers the given channel which will receive
	// a signal when the node detects that the Leader changes.
	RegisterLeaderChange(c chan<- bool)

	// RegisterSnapshotSync registers a channel to allow synchronization with
	// Snapshotting.
	RegisterSnapshotSync(ch chan<- chan struct{})

	// RegisterHWMUpdate registers a channel to receive highwater mark updates.
	RegisterHWMUpdate(c chan<- uint64)

	// BroadcastHighWatermark sets the high watermark across the cluster.
	BroadcastHighWatermark(value uint64) error
}

// Service is a CDC service that reads events from a channel and processes them.
// It is used to stream changes to an HTTP endpoint.
type Service struct {
	serviceID   string
	nodeID      string
	dir         string
	hwmFilePath string
	clstr       Cluster

	// in is the channel from which the CDC events are read.
	in <-chan *proto.CDCIndexedEventGroup

	// sink is the sink to which the CDC events are sent.
	sink Sink

	// transmitTimeout is the timeout for transmitting events to the endpoint.
	transmitTimeout time.Duration

	// transmitMaxRetries is the maximum number of retries for sending events to the endpoint.
	transmitMaxRetries int

	// transmitMinBackoff is the delay between retries for sending events to the endpoint.
	transmitMinBackoff time.Duration

	// transmitMaxBackoff is the maximum backoff time for retries when using exponential backoff.
	transmitMaxBackoff time.Duration

	// transmitRetryPolicy defines the retry policy to use when sending events to the endpoint.
	transmitRetryPolicy RetryPolicy

	// maxBatchSz is the maximum number of events to send in a single batch to the endpoint.
	maxBatchSz int

	// maxBatchDelay is the maximum delay before sending a batch of events, regardless
	// of the number of events ready for sending. This is used to ensure that
	// we don't wait too long for a batch to fill up.
	maxBatchDelay time.Duration

	// fifo is the persistent queue that collects CDC events generated on this node.
	// The CDC service stores these events regardless of its leader status. This allows
	// the service to recover from leader changes and ensure that every event is transmitted
	// at least once to the webhook endpoint.
	fifo *Queue

	// batcher implements the batching of CDC events before transmission to the webhook. The
	// contents of this queue do not persist across restarts or leader changes.
	batcher *queue.Queue[*proto.CDCIndexedEventGroup]

	// highWatermark is the index of the last event that was successfully sent to the webhook
	// by the cluster.
	highWatermark atomic.Uint64

	// highWatermarkInterval is the interval at which the high watermark is written to the store.
	// This is used to ensure that the high watermark is written periodically.
	highWatermarkInterval time.Duration

	// Channel to receive notifications of leader changes.
	leaderObCh chan bool
	isLeader   rsync.AtomicBool

	// Channel to receive notifications of snapshot requests.
	snapshotCh chan chan struct{}

	// Channel to receive high watermark updates from the cluster.
	hwmObCh chan uint64

	// For CDC shutdown.
	wg             sync.WaitGroup
	done           chan struct{}
	batcherStop    chan struct{}
	batcherDrained chan struct{}
	started        rsync.AtomicBool

	// For white box testing
	hwmLeaderUpdated   atomic.Uint64
	hwmFollowerUpdated atomic.Uint64
	endpointRetries    atomic.Uint64
	flushRx            atomic.Uint64
	writesToBatcher    atomic.Uint64

	logger *log.Logger
}

// NewService creates a new CDC service. The service reads the CDC events it
// is to deliver from in.
func NewService(nodeID, dir string, clstr Cluster, in <-chan *proto.CDCIndexedEventGroup, cfg *Config) (*Service, error) {
	// Build the TLS configuration from the config fields
	tlsConfig, err := cfg.TLSConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}

	// Create sink based on configuration
	sinkConfig := SinkConfig{
		Endpoint:        cfg.Endpoint,
		TLSConfig:       tlsConfig,
		TransmitTimeout: cfg.TransmitTimeout,
	}
	sink, err := NewSink(sinkConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create sink: %w", err)
	}

	srv := &Service{
		serviceID:             cfg.ServiceID,
		nodeID:                nodeID,
		dir:                   filepath.Join(dir, "cdc"),
		clstr:                 clstr,
		in:                    in,
		sink:                  sink,
		transmitTimeout:       cfg.TransmitTimeout,
		transmitMinBackoff:    cfg.TransmitMinBackoff,
		transmitMaxBackoff:    cfg.TransmitMaxBackoff,
		transmitRetryPolicy:   cfg.TransmitRetryPolicy,
		maxBatchSz:            cfg.MaxBatchSz,
		maxBatchDelay:         cfg.MaxBatchDelay,
		batcher:               queue.New[*proto.CDCIndexedEventGroup](cfg.MaxBatchSz, cfg.MaxBatchSz, cfg.MaxBatchDelay),
		highWatermarkInterval: cfg.HighWatermarkInterval,
		leaderObCh:            make(chan bool, leaderChanLen),
		snapshotCh:            make(chan chan struct{}),
		hwmObCh:               make(chan uint64, leaderChanLen),
		done:                  make(chan struct{}),
		batcherStop:           make(chan struct{}),
		batcherDrained:        make(chan struct{}),
		logger:                log.New(os.Stderr, "[cdc-service] ", log.LstdFlags),
	}

	if cfg.TransmitMaxRetries == nil {
		srv.transmitMaxRetries = retryForever
	} else {
		srv.transmitMaxRetries = *cfg.TransmitMaxRetries
	}

	// Ensure the CDC directory exists, and move any existing FIFO DB to its correct location.
	if err := os.MkdirAll(srv.dir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create CDC service directory: %w", err)
	}
	cdcDB90Path := filepath.Join(dir, cdcDB)
	if fileExists(cdcDB90Path) {
		if err := fsutil.Rename(cdcDB90Path, filepath.Join(srv.dir, cdcDB)); err != nil {
			return nil, fmt.Errorf("failed to move existing FIFO DB to CDC service directory: %w", err)
		}
	}

	fifo, err := NewQueue(filepath.Join(srv.dir, cdcDB))
	if err != nil {
		return nil, err
	}
	srv.fifo = fifo

	// The high watermark starts at zero, meaning this node knows nothing about what
	// has been delivered. Anything sitting in the FIFO is assumed not to have been
	// sent to the webhook, which ensures we meet the at-least-once guarantee.
	//
	// The watermark cannot be inferred from the FIFO. Each FIFO key is the highest
	// index in a batch, so no value derived from the first key is safe to broadcast.
	// Other nodes batch the same events differently, and would prune events this
	// node has not delivered. A zero watermark is never broadcast. It advances only
	// when this node delivers a batch, or receives an HWM update from the Leader.

	return srv, nil
}

// Start starts the CDC service.
func (s *Service) Start() (retErr error) {
	defer func() {
		s.started.SetBool(retErr == nil)
	}()

	if s.started.Is() {
		return fmt.Errorf("service already started")
	}

	s.clstr.RegisterLeaderChange(s.leaderObCh)
	s.clstr.RegisterSnapshotSync(s.snapshotCh)
	s.clstr.RegisterHWMUpdate(s.hwmObCh)

	s.wg.Add(2)
	go s.writeToBatcher()
	go s.mainLoop()

	if s.serviceID == "" {
		s.logger.Printf("service started with node ID %s", s.nodeID)
	} else {
		s.logger.Printf("service started with ID %s, node ID %s", s.serviceID, s.nodeID)
	}
	return nil
}

// Stop stops the CDC service. Any events still buffered on the input channel
// or held by the batcher are flushed to the FIFO before Stop returns, so a
// clean shutdown does not lose events the database has already committed.
//
// Stop must only be called after the source of events (the Store, in
// practice) has been shut down. Otherwise the drain may miss events, and an
// undrained input channel can stall the FSM once its buffer fills.
func (s *Service) Stop() {
	if s.started.IsNot() {
		return
	}
	close(s.batcherStop)
	<-s.batcherDrained
	close(s.done)
	s.wg.Wait()
	s.batcher.Close()
	s.fifo.Close()
	if s.sink != nil {
		s.sink.Close()
	}
	s.started.Unset()
}

// HighWatermark returns the high watermark of the CDC service. This
// is the index of the last event that this node is sure has been
// sent to the webhook by the cluster.
func (s *Service) HighWatermark() uint64 {
	return s.highWatermark.Load()
}

// NumEndpointRetries returns the number of retries performed when sending
// events to the endpoint.
func (s *Service) NumEndpointRetries() uint64 {
	return s.endpointRetries.Load()
}

// IsLeader returns whether the CDC service is running on the Leader.
func (s *Service) IsLeader() bool {
	return s.isLeader.Is()
}

// SetLeader sets the leader status of the CDC service. This is typically
// performed automatically by the cluster when leadership changes but
// explicitly setting it is useful for testing. It is not recommended to
// call this method outside of tests.
func (s *Service) SetLeader(isLeader bool) {
	s.leaderObCh <- isLeader
}

// Stats returns statistics about the CDC service.
func (s *Service) Stats() (map[string]any, error) {
	stats := map[string]any{
		"node_id":        s.nodeID,
		"dir":            s.dir,
		"highwater_mark": s.HighWatermark(),
		"is_leader":      s.IsLeader(),
		"sink":           s.sink.String(),
		"fifo": map[string]any{
			"has_next": s.fifo.HasNext(),
			"length":   s.fifo.Len(),
		},
	}
	if s.serviceID != "" {
		stats["service_id"] = s.serviceID
	}
	return stats, nil
}

func (s *Service) mainLoop() {
	defer s.wg.Done()

	var leaderStop, leaderDone chan struct{}
	var followerStop, followerDone chan struct{}

	// Helper function to stop leader loop
	stopLeaderLoop := func() {
		if leaderStop != nil {
			close(leaderStop)
			<-leaderDone
			leaderStop = nil
			leaderDone = nil
		}
	}

	// Helper function to stop follower loop
	stopFollowerLoop := func() {
		if followerStop != nil {
			close(followerStop)
			<-followerDone
			followerStop = nil
			followerDone = nil
		}
	}

	// Cleanup on exit
	defer func() {
		stopLeaderLoop()
		stopFollowerLoop()
	}()

	// Start in follower state.
	followerStop, followerDone = s.followerLoop()

	for {
		select {
		case leaderNow := <-s.leaderObCh:
			if leaderNow == s.isLeader.Is() {
				continue
			}
			s.isLeader.SetBool(leaderNow)
			if s.isLeader.Is() {
				s.logger.Printf("leadership changed, this node (ID:%s) now leader, starting CDC transmission",
					s.nodeID)
				stopFollowerLoop()
				leaderStop, leaderDone = s.leaderLoop()
			} else {
				s.logger.Printf("leadership changed, this node (ID:%s) no longer leader, pausing CDC transmission",
					s.nodeID)
				stopLeaderLoop()
				followerStop, followerDone = s.followerLoop()
			}

		case req := <-s.batcher.C:
			numBatcherReads.Add(1)
			func() {
				// Whatever happens to this batch, any flush waiters attached
				// to it must be released.
				defer req.Close()

				if len(req.Objects) == 1 && req.Objects[0].Flush {
					// Nothing but a flush request, short-circuit out.
					s.flushRx.Add(1)
					return
				}

				// Get the highest index in this batch, for enqueueing to FIFO.
				hiIdx := uint64(0)
				for i := range req.Objects {
					if req.Objects[i].Index > hiIdx {
						hiIdx = req.Objects[i].Index
					}
					if req.Objects[i].Flush {
						s.flushRx.Add(1)
					}
				}

				b, err := cdcjson.MarshalToEnvelopeJSON(s.serviceID, s.nodeID, true, req.Objects)
				if err != nil {
					s.logger.Printf("error marshalling batch for FIFO: %v", err)
					return
				}

				// Compress the marshalled data before enqueuing to FIFO
				compressedData, err := flate.Compress(b)
				if err != nil {
					s.logger.Printf("error compressing batch for FIFO: %v", err)
					return
				}

				if err := s.fifo.Enqueue(&Event{Index: hiIdx, Data: compressedData}); err != nil {
					s.logger.Printf("error writing batch to FIFO: %v", err)
				}
			}()

		case <-s.done:
			return
		}
	}
}

// writeToBatcher handles events sent to this service. It writes the events to the
// internal batcher. Writing to the batcher happens regardless of whether this service
// is running on the leader or a follower.
func (s *Service) writeToBatcher() {
	defer s.wg.Done()
	defer close(s.batcherDrained)
	for {
		select {
		case o := <-s.in:
			if o == nil {
				// Channel closed, flush anything pending and exit.
				s.flushBatcher()
				return
			}
			if o.Index != 0 && o.Index <= s.highWatermark.Load() {
				// High watermark has advanced since we processed these CDC events.
				// This could happen on followers if the Leader has advanced the HWM
				// but this node hasn't even had the event generated by its underlying
				// database yet.
				numBatcherWriteIgnored.Add(1)
				continue
			}
			if _, err := s.batcher.WriteOne(o, nil); err != nil {
				s.logger.Printf("error writing CDC events to batcher: %v", err)
			} else {
				s.writesToBatcher.Add(1)
				numBatcherWrites.Add(1)
				numBatcherEventsWrite.Add(int64(len(o.Events)))
			}

		case ch := <-s.snapshotCh:
			numSnapshotSync.Add(1)
			func() {
				defer close(ch) // Snapshotting can proceed once we return.

				evg := &proto.CDCIndexedEventGroup{
					Flush: true,
				}
				fc := make(queue.FlushChannel)
				if _, err := s.batcher.WriteOne(evg, fc); err != nil {
					s.logger.Printf("error writing CDC flush event to batcher: %v", err)
					return
				}

				s.batcher.Flush()
				select {
				case <-fc: // Wait for CDC to write to BoltDB.
				case <-s.done: // Or detect we're shutting down.
				}
			}()
		case <-s.batcherStop:
			// Shutdown requested. The event source is down, so nothing new
			// can arrive on s.in. Drain whatever is still buffered, flush it
			// to the FIFO, and only then exit.
			s.drainInput()
			return
		}
	}
}

// drainInput reads any events still buffered on the input channel into the
// batcher, then flushes the batcher so the events reach the FIFO.
func (s *Service) drainInput() {
	for {
		select {
		case o := <-s.in:
			if o == nil {
				s.flushBatcher()
				return
			}
			if o.Index != 0 && o.Index <= s.highWatermark.Load() {
				stats.Add(numBatcherWriteIgnored, 1)
				continue
			}
			if _, err := s.batcher.WriteOne(o, nil); err != nil {
				s.logger.Printf("error writing CDC events to batcher during drain: %v", err)
			} else {
				s.writesToBatcher.Add(1)
				stats.Add(numBatcherWrites, 1)
				stats.Add(numBatcherEventsWrite, int64(len(o.Events)))
			}
		default:
			// Input channel is empty.
			s.flushBatcher()
			return
		}
	}
}

// flushBatcher appends a flush marker to the batcher and waits until the
// batch containing it has been persisted to the FIFO by the main loop.
func (s *Service) flushBatcher() {
	evg := &proto.CDCIndexedEventGroup{
		Flush: true,
	}
	fc := make(queue.FlushChannel)
	if _, err := s.batcher.WriteOne(evg, fc); err != nil {
		s.logger.Printf("error writing CDC flush event to batcher: %v", err)
		return
	}
	s.batcher.Flush()
	select {
	case <-fc: // Wait for the main loop to write the batch to BoltDB.
	case <-time.After(shutdownFlushTimeout):
		s.logger.Printf("timed out waiting for final CDC batch to persist to FIFO")
	}
}

// leaderLoop handles CDC operations when this service is running on the leader.
// It reads from FIFO, processes batches, sends to HTTP endpoint, and broadcasts the high watermark.
func (s *Service) leaderLoop() (chan struct{}, chan struct{}) {
	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		// Start periodic high watermark update handling
		hwmStop, hwmDone := s.leaderHWMLoop()
		defer func() {
			if hwmStop != nil {
				close(hwmStop)
				<-hwmDone
			}
		}()

		for {
			select {
			case <-stop:
				return

			case ev := <-s.fifo.C:
				if ev == nil {
					return
				}
				if ev.Index <= s.highWatermark.Load() {
					// High watermark has advanced since we read this event from the FIFO.
					// This could happen on followers if the Leader has advanced the HWM
					// but this node hasn't even had the event generated by its underlying
					// database yet.
					numHWMIgnored.Add(1)
					continue
				}

				// Decompress the data read from FIFO into a byte slice. We need to do this
				// so the sink can handle the request properly.
				decompressed, err := flate.Decompress(ev.Data)
				if err != nil {
					// The batch can never be sent, so drop it and advance the
					// high watermark past it, as for a batch that exhausts
					// its retries.
					s.logger.Printf("error decompressing data for batch from FIFO, dropping it: %v", err)
					s.highWatermark.Store(ev.Index)
					continue
				}

				nRetries := 0
				retryDelay := s.transmitMinBackoff
				sentOK := false
				for {
					numBytesTx.Add(int64(len(decompressed)))
					_, err := s.sink.Write(decompressed)
					if err == nil {
						sentOK = true
						break
					}
					numEventTxFailed.Add(1)

					if s.transmitMaxRetries != retryForever && nRetries == s.transmitMaxRetries {
						s.logger.Printf("failed to send request to endpoint after %d retries, last error: %v", nRetries, err)
						numDroppedFailedToSend.Add(1)
						break
					}

					// OK, need to prep for a retry.
					nRetries++
					if s.transmitRetryPolicy == ExponentialRetryPolicy {
						retryDelay *= 2
						if retryDelay > s.transmitMaxBackoff {
							retryDelay = s.transmitMaxBackoff
						}
					}
					numRetries.Add(1)
					s.endpointRetries.Add(1)

					// Sleep, but detect any shutdown request while sleeping.
					t := time.NewTimer(retryDelay)
					select {
					case <-stop:
						t.Stop()
						return
					case <-t.C:
					}
				}
				if sentOK {
					numEventsTxOK.Add(1)
				}
				// Whether the batch was sent or dropped, this node is finished
				// with it. Advance the high watermark so the batch is pruned
				// from every node's FIFO and never resent.
				s.highWatermark.Store(ev.Index)
			}
		}
	}()

	return stop, done
}

// leaderHWMLoop handles periodic high watermark operations for leaders.
// It broadcasts the HWM to the cluster, writes it to disk, and prunes the FIFO.
func (s *Service) leaderHWMLoop() (chan struct{}, chan struct{}) {
	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		hwmPersisted := uint64(0)
		hwmTicker := time.NewTicker(s.highWatermarkInterval)
		defer hwmTicker.Stop()
		for {
			select {
			case <-stop:
				return

			case <-hwmTicker.C:
				hwm := s.highWatermark.Load()
				if hwm == 0 {
					continue
				}
				// Continually broadcast the high watermark, even if it
				// hasn't advanced since the last time. This ensures that
				// followers get the update even if there are no new events,
				// or nodes that join the cluster get the current HWM.
				if err := s.clstr.BroadcastHighWatermark(hwm); err != nil {
					s.logger.Printf("error broadcasting high watermark to Cluster - this will affect CDC operation: %v", err)
					if strings.Contains(err.Error(), "unauthorized") {
						s.logger.Println("did you forget to set authentication credentials for cdc-hwm-update?")
					}
				}
				// While we always broadcast the high watermark, we only prune the
				// FIFO if it has advanced since the last time we did so. There
				// is no need to prune it multiple times for the same HWM.
				if hwm <= hwmPersisted {
					continue
				}
				if err := s.fifo.DeleteRange(hwm); err != nil {
					s.logger.Printf("error deleting events up to high watermark from FIFO: %v", err)
				}
				s.hwmLeaderUpdated.Add(1)
				hwmPersisted = hwm
			}
		}
	}()

	return stop, done
}

// followerLoop handles CDC operations when this service is running on a follower.
func (s *Service) followerLoop() (chan struct{}, chan struct{}) {
	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case hwm := <-s.hwmObCh:
				// The high watermark only ever advances. Ignore duplicate
				// updates, and updates that lag what this node already
				// knows, such as from a new leader that has yet to catch
				// up with what this node delivered while it was leader.
				if hwm <= s.highWatermark.Load() {
					continue
				}
				// This means all events up to this high watermark have been
				// successfully sent to the webhook by the cluster. We can
				// delete all events up to and including that point from our FIFO.
				if err := s.fifo.DeleteRange(hwm); err != nil {
					s.logger.Printf("error deleting events up to high watermark from FIFO: %v", err)
				}
				s.highWatermark.Store(hwm)
				s.hwmFollowerUpdated.Add(1)
			}
		}
	}()

	return stop, done
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
