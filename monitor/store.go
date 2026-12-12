// Package monitor collects and retains timestamped samples from named sources.
package monitor

import (
	"errors"
	"sync"
	"time"
)

// Default retention limits for a Store.
const (
	DefaultCapacity = 90
	DefaultMaxAge   = 15 * time.Minute
)

// Sample holds the results of one collection pass. Timestamp is the time
// collection began. Values and Errors are keyed by source name.
// All maps and their contents must be treated as read-only once stored.
type Sample struct {
	Timestamp time.Time                 `json:"timestamp"`
	Values    map[string]map[string]any `json:"values"`
	Errors    map[string]string         `json:"errors,omitempty"`
}

// Store retains the most recent samples by timestamp. It is safe for
// concurrent use.
type Store struct {
	mu      sync.Mutex
	samples []Sample // Ring in timestamp order, starting at oldest.
	oldest  int
	count   int
	maxAge  time.Duration
}

// NewStore creates a store bounded by both capacity and maxAge.
// A zero limit selects its default.
func NewStore(capacity int, maxAge time.Duration) (*Store, error) {
	if capacity < 0 || maxAge < 0 {
		return nil, errors.New("store capacity and maximum age must be non-negative")
	}
	if capacity == 0 {
		capacity = DefaultCapacity
	}
	if maxAge == 0 {
		maxAge = DefaultMaxAge
	}
	return &Store{samples: make([]Sample, capacity), maxAge: maxAge}, nil
}

// Add stores a sample, replacing any sample with the same timestamp.
// Samples outside the retention limits are discarded. The caller must
// keep the sample's maps and their contents immutable after calling Add.
func (s *Store) Add(sample Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.expire()
	sample.Timestamp = sample.Timestamp.UTC()
	if sample.Timestamp.Before(cutoff) {
		return
	}

	pos := s.upperBound(sample.Timestamp)
	if pos > 0 && s.samples[s.slot(pos-1)].Timestamp.Equal(sample.Timestamp) {
		s.samples[s.slot(pos-1)] = sample
		return
	}
	if s.count == len(s.samples) {
		if pos == 0 {
			return
		}
		s.dropOldest()
		pos--
	}
	// In normal collection order pos == count, so this is a ring append.
	for i := s.count; i > pos; i-- {
		s.samples[s.slot(i)] = s.samples[s.slot(i-1)]
	}
	s.samples[s.slot(pos)] = sample
	s.count++
}

// AtOrBefore returns the newest retained sample at or before t.
// The returned sample's contents are read-only.
func (s *Store) AtOrBefore(t time.Time) (Sample, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	pos := s.upperBound(t)
	if pos == 0 {
		return Sample{}, false
	}
	return s.samples[s.slot(pos-1)], true
}

// All returns the retained samples oldest first. The slice belongs to the
// caller, but the contents of each sample are read-only.
func (s *Store) All() []Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	samples := make([]Sample, s.count)
	for i := range samples {
		samples[i] = s.samples[s.slot(i)]
	}
	return samples
}

// slot maps a position in timestamp order to its backing array index.
func (s *Store) slot(pos int) int {
	return (s.oldest + pos) % len(s.samples)
}

// upperBound returns the position after the last sample at or before t.
func (s *Store) upperBound(t time.Time) int {
	pos := s.count
	for pos > 0 && s.samples[s.slot(pos-1)].Timestamp.After(t) {
		pos--
	}
	return pos
}

func (s *Store) dropOldest() {
	s.samples[s.oldest] = Sample{}
	s.oldest = s.slot(1)
	s.count--
}

func (s *Store) expire() time.Time {
	cutoff := time.Now().Add(-s.maxAge)
	for s.count > 0 && s.samples[s.oldest].Timestamp.Before(cutoff) {
		s.dropOldest()
	}
	return cutoff
}
