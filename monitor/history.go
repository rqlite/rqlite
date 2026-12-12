// Package monitor collects and retains timestamped samples from named sources.
package monitor

import (
	"errors"
	"sync"
	"time"
)

// Default retention limits for a History.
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

// History retains the most recent samples by timestamp. It is safe for
// concurrent use.
type History struct {
	mu      sync.Mutex
	samples []Sample // Ring in timestamp order, starting at oldest.
	oldest  int
	count   int
	maxAge  time.Duration
}

// NewHistory creates a history bounded by both capacity and maxAge.
// A zero limit selects its default.
func NewHistory(capacity int, maxAge time.Duration) (*History, error) {
	if capacity < 0 || maxAge < 0 {
		return nil, errors.New("history capacity and maximum age must be non-negative")
	}
	if capacity == 0 {
		capacity = DefaultCapacity
	}
	if maxAge == 0 {
		maxAge = DefaultMaxAge
	}
	return &History{samples: make([]Sample, capacity), maxAge: maxAge}, nil
}

// Add stores a sample, replacing any sample with the same timestamp.
// Samples outside the retention limits are discarded. The caller must
// keep the sample's maps and their contents immutable after calling Add.
func (h *History) Add(s Sample) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cutoff := h.expire()
	s.Timestamp = s.Timestamp.UTC()
	if s.Timestamp.Before(cutoff) {
		return
	}

	pos := h.upperBound(s.Timestamp)
	if pos > 0 && h.samples[h.slot(pos-1)].Timestamp.Equal(s.Timestamp) {
		h.samples[h.slot(pos-1)] = s
		return
	}
	if h.count == len(h.samples) {
		if pos == 0 {
			return
		}
		h.dropOldest()
		pos--
	}
	// In normal collection order pos == count, so this is a ring append.
	for i := h.count; i > pos; i-- {
		h.samples[h.slot(i)] = h.samples[h.slot(i-1)]
	}
	h.samples[h.slot(pos)] = s
	h.count++
}

// AtOrBefore returns the newest retained sample at or before t.
// The returned sample's contents are read-only.
func (h *History) AtOrBefore(t time.Time) (Sample, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.expire()
	pos := h.upperBound(t)
	if pos == 0 {
		return Sample{}, false
	}
	return h.samples[h.slot(pos-1)], true
}

// All returns the retained samples oldest first. The slice belongs to the
// caller, but the contents of each sample are read-only.
func (h *History) All() []Sample {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.expire()
	samples := make([]Sample, h.count)
	for i := range samples {
		samples[i] = h.samples[h.slot(i)]
	}
	return samples
}

// slot maps a position in timestamp order to its backing array index.
func (h *History) slot(pos int) int {
	return (h.oldest + pos) % len(h.samples)
}

// upperBound returns the position after the last sample at or before t.
func (h *History) upperBound(t time.Time) int {
	pos := h.count
	for pos > 0 && h.samples[h.slot(pos-1)].Timestamp.After(t) {
		pos--
	}
	return pos
}

func (h *History) dropOldest() {
	h.samples[h.oldest] = Sample{}
	h.oldest = h.slot(1)
	h.count--
}

func (h *History) expire() time.Time {
	cutoff := time.Now().Add(-h.maxAge)
	for h.count > 0 && h.samples[h.oldest].Timestamp.Before(cutoff) {
		h.dropOldest()
	}
	return cutoff
}
