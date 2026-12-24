package metrics

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// TestBufferOrderAndLookup checks that lookups follow timestamp order even
// when samples arrive out of order or replace an earlier reading.
func TestBufferOrderAndLookup(t *testing.T) {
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

		// The final write for second 2 must not displace seconds 3, 4 or 5.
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

		// A lookup between samples must never return a future reading.
		for _, tc := range []struct {
			query    time.Time
			expected int
		}{
			{at(2), 0}, // Evicted.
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

		// The caller's copy must survive slot reuse, and edits must stay local.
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

// TestBufferExpiry checks the exact age cutoff on both reads and writes.
func TestBufferExpiry(t *testing.T) {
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

		// With no new writes, the reads themselves must enforce the cutoff.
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

// TestBufferConcurrentAccess checks that concurrent readers and writers
// leave the newest samples in timestamp order.
func TestBufferConcurrentAccess(t *testing.T) {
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

	// Only samples from goroutines assigned timestamps in the final 10 ms
	// should survive, regardless of the order in which the goroutines ran.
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
