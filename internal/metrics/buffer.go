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
func (s *buffer) add(sample Sample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.expire()
	if sample.Timestamp.Before(cutoff) {
		return
	}

	// Replace a duplicate in place so it never evicts a different sample.
	pos := s.upperBound(sample.Timestamp)
	if pos > 0 && s.samples[s.slot(pos-1)].Timestamp.Equal(sample.Timestamp) {
		s.samples[s.slot(pos-1)] = sample
		return
	}

	// Keep the newest samples by timestamp. If the incoming sample is
	// the oldest, discard it instead of evicting a newer one.
	if s.count == len(s.samples) {
		if pos == 0 {
			return
		}
		s.dropOldest()
		pos-- // Removing the oldest sample shifts the insertion point back one.
	}

	// If the clock moved backwards, shift newer samples to make room.
	// Normally samples arrive in timestamp order and this loop does nothing.
	for i := s.count; i > pos; i-- {
		s.samples[s.slot(i)] = s.samples[s.slot(i-1)]
	}
	s.samples[s.slot(pos)] = sample
	s.count++
}

// atOrBefore returns the newest retained sample at or before t.
// Use it to see the last recorded values when t falls between collection passes.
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
// This lets callers count from the oldest sample even after the ring wraps.
func (s *buffer) slot(pos int) int {
	return (s.oldest + pos) % len(s.samples)
}

// upperBound returns the position after the last sample at or before t.
// This is where a new sample at t belongs. The preceding position, if any,
// holds the sample that atOrBefore should return. Start at the newest
// sample so an in-order append needs only one comparison here.
func (s *buffer) upperBound(t time.Time) int {
	pos := s.count
	for pos > 0 && s.samples[s.slot(pos-1)].Timestamp.After(t) {
		pos--
	}
	return pos
}

func (s *buffer) dropOldest() {
	// Clear the slot so it no longer keeps the evicted sample's maps alive.
	s.samples[s.oldest] = Sample{}
	s.oldest = s.slot(1)
	s.count--
}

// expire runs on reads as well as writes so stale samples disappear even
// when collection has stopped.
func (s *buffer) expire() time.Time {
	cutoff := time.Now().Add(-s.maxAge)
	for s.count > 0 && s.samples[s.oldest].Timestamp.Before(cutoff) {
		s.dropOldest()
	}
	return cutoff
}
