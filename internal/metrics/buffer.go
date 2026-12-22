package metrics

import (
	"sync"
	"time"
)

// buffer keeps samples in timestamp order, bounded by both age and count.
type buffer struct {
	mu      sync.Mutex
	samples []Sample
	oldest  int // Physical index in samples corresponding to logical position 0.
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
	pos := s.insertionPosition(sample.Timestamp)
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
	// The sample just before the insertion point is the last one at or before t.
	pos := s.insertionPosition(t)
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
	return s.copyFrom(0)
}

// since returns samples strictly after t so clients can poll using the
// last timestamp they received without repeating that sample.
func (s *buffer) since(t time.Time) []Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	return s.copyFrom(s.insertionPosition(t))
}

// copyFrom starts at logical position pos so a poll for one new sample
// only copies that sample. The caller must hold s.mu.
func (s *buffer) copyFrom(pos int) []Sample {
	samples := make([]Sample, s.count-pos)
	for i := range samples {
		samples[i] = s.samples[s.slot(pos+i)]
	}
	return samples
}

// slot maps a logical position in timestamp order to an index in the
// buffer's backing array. Position 0 maps to s.oldest. As positions
// increase, the array index wraps from the last element back to 0.
func (s *buffer) slot(pos int) int {
	return (s.oldest + pos) % len(s.samples)
}

// insertionPosition returns the logical position immediately after all
// samples at or before t. It ranges from 0 (before the oldest sample)
// to s.count (after the newest), inclusive. Logical positions never wrap.
// Use slot to convert a position to an array index.
func (s *buffer) insertionPosition(t time.Time) int {
	// Search backwards so an in-order append needs only one comparison.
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
