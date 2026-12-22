package metrics

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"log"
	"math"
	"slices"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rsync"
)

// Default sampling interval and retention limits.
const (
	DefaultInterval = 10 * time.Second
	DefaultMaxAge   = 30 * time.Minute
	DefaultCapacity = int(DefaultMaxAge / DefaultInterval)
)

// Config controls a Sampler. Zero values select the defaults.
type Config struct {
	NodeID   string
	Dir      string // Directory for sample history. Empty keeps samples in memory only.
	Interval time.Duration
	Capacity int
	MaxAge   time.Duration
}

// Source groups metrics read together from a subsystem.
type Source struct {
	Namespace string
	// Fields are relative to Namespace.
	Fields []Definition
	// Read returns a fresh map keyed by each field's exact Name, including
	// any dots. The sampler retains the map directly, so the source must
	// leave the map and its values unchanged after returning.
	Read func() (map[string]any, error)
}

// Sample holds one collection pass. Timestamp is the UTC start of the pass.
// Values and Errors are keyed by namespace. Readers share these maps with
// the sampler and must treat them as read-only.
type Sample struct {
	Timestamp time.Time                 `json:"timestamp"`
	Values    map[string]map[string]any `json:"values"`
	Errors    map[string]string         `json:"errors,omitempty"`
}

// Sampler periodically records all registered metrics, Go runtime metrics,
// and any additional sources supplied at construction.
type Sampler struct {
	cfg     Config
	sources []Source
	runCAS  rsync.CheckAndSet
	buffer  buffer
}

// NewSampler prepares a sampler and restores any saved history for this node.
// Collection begins when Run is called.
func NewSampler(cfg Config, sources ...Source) (*Sampler, error) {
	if cfg.Interval < 0 || cfg.Capacity < 0 || cfg.MaxAge < 0 {
		return nil, errors.New("sampling interval, capacity and maximum age must be non-negative")
	}
	if cfg.Interval == 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.Capacity == 0 {
		cfg.Capacity = DefaultCapacity
	}
	if cfg.MaxAge == 0 {
		cfg.MaxAge = DefaultMaxAge
	}
	s := &Sampler{cfg: cfg, sources: append([]Source{runtimeSource()}, sources...)}
	// A source writes its entire namespace at once, so sharing a namespace
	// would overwrite values collected earlier in the same pass.
	seen := make(map[string]bool)
	Do(func(d Definition, _ expvar.Var) { seen[d.Namespace] = true })
	for i, src := range s.sources {
		if src.Namespace == "" || src.Read == nil {
			return nil, errors.New("a metric source requires a namespace and a read function")
		}
		if seen[src.Namespace] {
			return nil, fmt.Errorf("duplicate metric namespace %q", src.Namespace)
		}
		seen[src.Namespace] = true
		s.sources[i].Fields = slices.Clone(src.Fields)
	}
	s.buffer = newBuffer(cfg.Capacity, cfg.MaxAge)
	if err := s.restore(); err != nil {
		log.Printf("failed to restore metrics samples: %s", err)
	}
	return s, nil
}

// Definitions returns the metadata for all sources, including unavailable ones.
func (s *Sampler) Definitions() []Definition {
	var defs []Definition
	Do(func(d Definition, _ expvar.Var) { defs = append(defs, d) })
	for _, src := range s.sources {
		for _, d := range src.Fields {
			d.Namespace = src.Namespace
			defs = append(defs, d)
		}
	}
	return defs
}

// NodeID returns the ID of the node collecting the samples.
func (s *Sampler) NodeID() string { return s.cfg.NodeID }

// Interval returns the time between collection passes.
func (s *Sampler) Interval() time.Duration { return s.cfg.Interval }

// All returns the retained samples in timestamp order, oldest first.
func (s *Sampler) All() []Sample { return s.buffer.all() }

// Since returns retained samples strictly newer than t, oldest first.
func (s *Sampler) Since(t time.Time) []Sample { return s.buffer.since(t) }

// AtOrBefore returns the newest retained sample at or before t.
func (s *Sampler) AtOrBefore(t time.Time) (Sample, bool) { return s.buffer.atOrBefore(t) }

// Run collects immediately, then once per interval until ctx is canceled.
// Passes never overlap, so a slow source never has to handle concurrent
// reads from this sampler. An in-progress pass finishes before Run returns.
func (s *Sampler) Run(ctx context.Context) error {
	if err := s.runCAS.Begin("sampler"); err != nil {
		return fmt.Errorf("metrics sampler is already running: %w", err)
	}
	defer s.runCAS.End()
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.buffer.add(s.collect())
		if err := s.persist(); err != nil {
			log.Printf("failed to persist metrics samples: %s", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func (s *Sampler) collect() Sample {
	sample := Sample{Timestamp: time.Now().UTC(), Values: make(map[string]map[string]any)}
	Do(func(d Definition, v expvar.Var) {
		var value any
		switch v := v.(type) {
		case *expvar.Int:
			value = v.Value()
		case *expvar.Float:
			f := v.Value()
			// Non-finite floats cannot be represented in JSON.
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return
			}
			value = f
		default:
			return
		}
		fields := sample.Values[d.Namespace]
		if fields == nil {
			fields = make(map[string]any)
			sample.Values[d.Namespace] = fields
		}
		fields[d.Name] = value
	})
	for _, src := range s.sources {
		values, err := src.Read()
		if err != nil {
			// Keep the other namespaces usable when one source fails.
			if sample.Errors == nil {
				sample.Errors = make(map[string]string)
			}
			sample.Errors[src.Namespace] = err.Error()
			continue
		}
		sample.Values[src.Namespace] = values
	}
	return sample
}
