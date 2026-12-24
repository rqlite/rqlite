package metrics

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Test_BufferOrderAndLookup checks that the buffer keeps the newest samples
// in timestamp order and replaces a sample with the same timestamp.
// A lookup must return the latest sample at or before the requested time.
func Test_BufferOrderAndLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := newBuffer(3, time.Minute)
		start := time.Now().Add(-10 * time.Second)
		at := func(sec int) time.Time { return start.Add(time.Duration(sec) * time.Second) }
		if len(buf.all()) != 0 {
			t.Fatal("new buffer contains samples")
		}
		if _, ok := buf.atOrBefore(at(0)); ok {
			t.Fatal("found a sample in empty buffer")
		}

		// The buffer holds three samples. Adding an older sample last
		// should leave the samples at seconds 3, 4, and 5 in place.
		for _, sec := range []int{1, 3, 2, 5, 4, 2} {
			buf.add(Sample{Timestamp: at(sec)})
		}

		// Replace the middle sample without evicting either neighbor.
		buf.add(Sample{Timestamp: at(4), Values: map[string]map[string]any{"new": {"count": 42}}})
		all := buf.all()
		if len(all) != 3 {
			t.Fatalf("got %d samples, expected 3", len(all))
		}
		for i, s := range all {
			if !s.Timestamp.Equal(at(3 + i)) {
				t.Errorf("sample %d has timestamp %v, expected %v", i, s.Timestamp, at(3+i))
			}
		}
		if all[1].Values["new"]["count"] != 42 {
			t.Fatal("adding the same timestamp did not replace its value")
		}

		// A query just before second 4 should still return the sample at second 3.
		for _, tc := range []struct {
			query    time.Time
			expected int
		}{
			{at(2), 0}, // Zero means no retained sample is old enough.
			{at(3), 3},
			{at(4).Add(-time.Nanosecond), 3},
			{at(4), 4},
			{at(6), 5},
		} {
			s, ok := buf.atOrBefore(tc.query)
			if tc.expected == 0 {
				if ok {
					t.Errorf("lookup at %v returned sample at %v, expected no sample", tc.query, s.Timestamp)
				}
			} else if !ok {
				t.Errorf("lookup at %v returned no sample, expected sample at %v", tc.query, at(tc.expected))
			} else if !s.Timestamp.Equal(at(tc.expected)) {
				t.Errorf("lookup at %v returned sample at %v, expected %v", tc.query, s.Timestamp, at(tc.expected))
			}
		}

		// Changing the returned slice must leave the buffer intact, and
		// adding a sample to the buffer must leave the slice intact.
		all[2] = Sample{}
		buf.add(Sample{Timestamp: at(6)})
		if s, ok := buf.atOrBefore(at(5)); !ok || !s.Timestamp.Equal(at(5)) {
			t.Error("editing the returned slice changed the stored samples")
		}
		if !all[0].Timestamp.Equal(at(3)) {
			t.Error("adding a sample changed a previously returned slice")
		}
	})
}

// Test_BufferExpiry checks that a sample remains available at the age limit
// and disappears as soon as it exceeds that limit, even without new writes.
// The buffer must also discard samples that have already expired on arrival.
func Test_BufferExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const age = time.Minute
		buf := newBuffer(5, age)
		now := time.Now()

		// A sample exactly at the age limit is still visible.
		buf.add(Sample{Timestamp: now.Add(-age)})
		buf.add(Sample{Timestamp: now})
		if got := len(buf.all()); got != 2 {
			t.Fatalf("at the age boundary: got %d samples, expected 2", got)
		}

		// Advance just past the cutoff without adding another sample.
		time.Sleep(time.Nanosecond)
		if _, ok := buf.atOrBefore(now.Add(-age)); ok {
			t.Fatal("lookup returned expired sample")
		}
		time.Sleep(age)
		if got := buf.all(); len(got) != 0 {
			t.Fatalf("expired samples still visible after collection stopped: %v", got)
		}

		// An already expired sample should be discarded on arrival.
		buf.add(Sample{Timestamp: now})
		buf.add(Sample{Timestamp: time.Now()})
		if got := buf.all(); len(got) != 1 || !got[0].Timestamp.Equal(time.Now()) {
			t.Fatalf("expected only the fresh sample at %v, got %v", time.Now(), got)
		}
	})
}

// Test_BufferClockRollback checks that a full buffer accepts the first live
// sample after the clock moves behind every retained timestamp.
func Test_BufferClockRollback(t *testing.T) {
	buf := newBuffer(DefaultCapacity, DefaultMaxAge)
	// Each synctest starts at the same time. Fill the buffer over the
	// last 30 minutes of a 35-minute run, then reset the clock.
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(5 * time.Minute)
		for range DefaultCapacity {
			time.Sleep(DefaultInterval)
			buf.add(Sample{Timestamp: time.Now().UTC()})
		}
	})

	synctest.Test(t, func(t *testing.T) {
		now := time.Now().UTC()
		buf.add(Sample{Timestamp: now})
		if got, ok := buf.atOrBefore(now); !ok || !got.Timestamp.Equal(now) {
			t.Fatalf("expected a live sample at %v, got %v", now, got.Timestamp)
		}
		if got := buf.since(now); len(got) != 0 {
			t.Fatalf("expected no future samples after rollback, got %d", len(got))
		}
	})
}

// Test_BufferPartialClockRollback checks that a read after a clock rollback
// keeps samples up to and including the corrected time, even after the ring wraps.
func Test_BufferPartialClockRollback(t *testing.T) {
	buf := newBuffer(4, time.Minute)
	// After six samples the buffer holds seconds 3, 4, 5, and 6.
	synctest.Test(t, func(t *testing.T) {
		for range 6 {
			time.Sleep(time.Second)
			buf.add(Sample{Timestamp: time.Now().UTC()})
		}
	})

	synctest.Test(t, func(t *testing.T) {
		time.Sleep(4 * time.Second)
		now := time.Now().UTC()
		got := buf.all()
		if len(got) != 2 || !got[0].Timestamp.Equal(now.Add(-time.Second)) || !got[1].Timestamp.Equal(now) {
			t.Fatalf("expected only the samples at seconds 3 and 4, got %v", got)
		}
	})
}

// Test_BufferFutureSample checks that a sample even one nanosecond ahead of
// the clock cannot displace a valid sample when the buffer is full.
func Test_BufferFutureSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := newBuffer(1, time.Minute)
		now := time.Now().UTC()
		buf.add(Sample{Timestamp: now})
		buf.add(Sample{Timestamp: now.Add(time.Nanosecond)})
		if got := buf.all(); len(got) != 1 || !got[0].Timestamp.Equal(now) {
			t.Fatalf("expected only the sample at %v, got %v", now, got)
		}
	})
}

// Test_BufferConcurrentAccess checks that concurrent readers and writers
// leave the newest samples in timestamp order.
func Test_BufferConcurrentAccess(t *testing.T) {
	const capacity = 10
	buf := newBuffer(capacity, time.Hour)
	start := time.Now().Add(-time.Minute)

	// Mix reads and writes so the ring wraps while other goroutines inspect it.
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			ts := start.Add(time.Duration(i) * time.Millisecond)
			buf.add(Sample{Timestamp: ts})
			buf.atOrBefore(ts)
			buf.all()
		})
	}
	wg.Wait()

	// The ten latest timestamps should remain regardless of write order.
	all := buf.all()
	if len(all) != capacity {
		t.Fatalf("got %d samples, expected %d", len(all), capacity)
	}
	for i, s := range all {
		expected := start.Add(time.Duration(100-capacity+i) * time.Millisecond)
		if !s.Timestamp.Equal(expected) {
			t.Errorf("sample %d has timestamp %v, expected %v", i, s.Timestamp, expected)
		}
	}
}
