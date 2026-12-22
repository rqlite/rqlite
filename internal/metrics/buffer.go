package metrics

import (
	"sync"
	"time"
)

// buffer keeps samples in timestamp order, bounded by both age and count.
type buffer struct {
	mu      sync.Mutex
	samples []Sample
	oldest  int
	count   int
	maxAge  time.Duration
}

func newBuffer(capacity int, maxAge time.Duration) buffer {
	return buffer{samples: make([]Sample, capacity), maxAge: maxAge}
}

// add stores a sample, replacing any sample with the same timestamp.
// An out-of-order sample is possible if the system clock moves backwards.
func (s *buffer) add(sample Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.expire()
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

// atOrBefore returns the newest retained sample at or before t.
// The returned sample's contents are read-only.
func (s *buffer) atOrBefore(t time.Time) (Sample, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	pos := s.upperBound(t)
	if pos == 0 {
		return Sample{}, false
	}
	return s.samples[s.slot(pos-1)], true
}

// all returns the retained samples oldest first. The slice belongs to the
// caller, but the contents of each sample are read-only.
func (s *buffer) all() []Sample {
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
func (s *buffer) slot(pos int) int {
	return (s.oldest + pos) % len(s.samples)
}

// upperBound returns the position after the last sample at or before t.
func (s *buffer) upperBound(t time.Time) int {
	pos := s.count
	for pos > 0 && s.samples[s.slot(pos-1)].Timestamp.After(t) {
		pos--
	}
	return pos
}

func (s *buffer) dropOldest() {
	s.samples[s.oldest] = Sample{}
	s.oldest = s.slot(1)
	s.count--
}

func (s *buffer) expire() time.Time {
	cutoff := time.Now().Add(-s.maxAge)
	for s.count > 0 && s.samples[s.oldest].Timestamp.Before(cutoff) {
		s.dropOldest()
	}
	return cutoff
}
