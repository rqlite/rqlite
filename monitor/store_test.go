package monitor

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestStoreOrderAndLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, err := NewStore(3, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now().Add(-10 * time.Second)
		at := func(sec int) time.Time { return start.Add(time.Duration(sec) * time.Second) }
		if len(store.All()) != 0 {
			t.Fatal("new store contains samples")
		}
		if _, ok := store.AtOrBefore(at(0)); ok {
			t.Fatal("found a sample in empty store")
		}
		for _, sec := range []int{1, 3, 2, 5, 4, 2} {
			store.Add(Sample{Timestamp: at(sec)})
		}
		store.Add(Sample{Timestamp: at(4), Values: map[string]map[string]any{"new": {"count": 42}}})
		all := store.All()
		if len(all) != 3 {
			t.Fatalf("got %d samples, want 3", len(all))
		}
		for i, s := range all {
			if !s.Timestamp.Equal(at(3 + i)) {
				t.Errorf("sample %d has timestamp %v, want %v", i, s.Timestamp, at(3+i))
			}
		}
		if all[1].Values["new"]["count"] != 42 {
			t.Fatal("adding the same timestamp did not replace its value")
		}
		for _, tc := range []struct {
			query time.Time
			want  int
		}{
			{at(2), 0}, // Evicted.
			{at(3), 3},
			{at(4).Add(-time.Nanosecond), 3},
			{at(4), 4},
			{at(6), 5},
		} {
			s, ok := store.AtOrBefore(tc.query)
			if ok != (tc.want != 0) || (ok && !s.Timestamp.Equal(at(tc.want))) {
				t.Errorf("lookup %v returned (%v, %v), want sample %d", tc.query, s.Timestamp, ok, tc.want)
			}
		}
		// The caller owns the slice returned by All, even after ring wraparound.
		all[2] = Sample{}
		store.Add(Sample{Timestamp: at(6)})
		if s, ok := store.AtOrBefore(at(5)); !ok || !s.Timestamp.Equal(at(5)) {
			t.Error("editing the returned slice changed the stored samples")
		}
		if !all[0].Timestamp.Equal(at(3)) {
			t.Error("adding a sample changed a previously returned slice")
		}
	})
}

func TestStoreExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const age = time.Minute
		store, err := NewStore(5, age)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		store.Add(Sample{Timestamp: now.Add(-age)})
		store.Add(Sample{Timestamp: now})
		if got := len(store.All()); got != 2 {
			t.Fatalf("at the age boundary: got %d samples, want 2", got)
		}
		time.Sleep(time.Nanosecond)
		if _, ok := store.AtOrBefore(now.Add(-age)); ok {
			t.Fatal("lookup returned expired sample")
		}
		time.Sleep(age)
		if got := store.All(); len(got) != 0 {
			t.Fatalf("expired samples still visible after collection stopped: %v", got)
		}
		store.Add(Sample{Timestamp: now})
		store.Add(Sample{Timestamp: time.Now()})
		if got := store.All(); len(got) != 1 || !got[0].Timestamp.Equal(time.Now()) {
			t.Fatalf("got %v after adding expired and fresh samples", got)
		}
	})
}

func TestStoreConcurrentAccess(t *testing.T) {
	const capacity = 10
	store, err := NewStore(capacity, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Minute)
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			ts := start.Add(time.Duration(i) * time.Millisecond)
			store.Add(Sample{Timestamp: ts})
			store.AtOrBefore(ts)
			store.All()
		})
	}
	wg.Wait()
	all := store.All()
	if len(all) != capacity {
		t.Fatalf("got %d samples, want %d", len(all), capacity)
	}
	for i, s := range all {
		want := start.Add(time.Duration(100-capacity+i) * time.Millisecond)
		if !s.Timestamp.Equal(want) {
			t.Errorf("sample %d has timestamp %v, want %v", i, s.Timestamp, want)
		}
	}
}
