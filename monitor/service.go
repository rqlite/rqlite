package monitor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultInterval is the time between collection passes.
const DefaultInterval = 10 * time.Second

// Config identifies the node and controls collection and retention.
// Zero interval and retention limits select their defaults.
type Config struct {
	NodeID   string
	Interval time.Duration
	Capacity int
	MaxAge   time.Duration
}

type source struct {
	name  string
	stats func() (map[string]any, error)
}

// Service periodically collects data from registered sources into a Store.
type Service struct {
	nodeID   string
	store    *Store
	interval time.Duration
	running  atomic.Bool

	mu      sync.Mutex
	sources []source
}

// NewService creates a service. Collection begins when Run is called.
func NewService(cfg Config) (*Service, error) {
	if cfg.Interval < 0 {
		return nil, errors.New("collection interval must be non-negative")
	}
	if cfg.Interval == 0 {
		cfg.Interval = DefaultInterval
	}
	store, err := NewStore(cfg.Capacity, cfg.MaxAge)
	if err != nil {
		return nil, err
	}
	return &Service{nodeID: cfg.NodeID, store: store, interval: cfg.Interval}, nil
}

// NodeID returns the ID of the node that collected the samples.
func (s *Service) NodeID() string {
	return s.nodeID
}

// Interval returns the configured duration between collection passes.
func (s *Service) Interval() time.Duration {
	return s.interval
}

// All returns this node's retained samples, oldest first.
func (s *Service) All() []Sample {
	return s.store.All()
}

// AtOrBefore returns this node's newest retained sample at or before t.
func (s *Service) AtOrBefore(t time.Time) (Sample, bool) {
	return s.store.AtOrBefore(t)
}

// Store returns the service's sample store.
func (s *Service) Store() *Store {
	return s.store
}

// Register adds a named callback, which may be a component's Stats method.
// It takes effect on the next collection pass. Each successful call to
// stats must return values that remain immutable after the call returns.
func (s *Service) Register(name string, stats func() (map[string]any, error)) error {
	if name == "" || stats == nil {
		return errors.New("a source requires a name and stats callback")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, src := range s.sources {
		if src.name == name {
			return fmt.Errorf("source %q already registered", name)
		}
	}
	s.sources = append(s.sources, source{name: name, stats: stats})
	return nil
}

// Run collects immediately and then at the configured interval until ctx is
// canceled. It finishes any in-progress pass before returning. Only one Run
// may be active at a time.
func (s *Service) Run(ctx context.Context) error {
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("monitor service is already running")
	}
	defer s.running.Store(false)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.collect()
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func (s *Service) collect() {
	s.mu.Lock()
	sources := slices.Clone(s.sources)
	s.mu.Unlock()

	sample := Sample{
		Timestamp: time.Now(),
		Values:    make(map[string]map[string]any, len(sources)),
	}
	for _, src := range sources {
		values, err := src.stats()
		if err != nil {
			if sample.Errors == nil {
				sample.Errors = make(map[string]string)
			}
			sample.Errors[src.name] = err.Error()
			continue
		}
		sample.Values[src.name] = values
	}
	s.store.Add(sample)
}
