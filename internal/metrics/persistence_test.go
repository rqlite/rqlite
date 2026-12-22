package metrics

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rqlite/rqlite/v10/internal/fsutil"
)

// TestSamplerRestart checks that each pass saves the full window, including
// source errors and readings that would lose precision as floating point.
func TestSamplerRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Config{Dir: filepath.Join(t.TempDir(), "metrics"), NodeID: "node1", Capacity: 3}
		calls := 0
		src := Source{Namespace: "test", Read: func() (map[string]any, error) {
			calls++
			if calls == 2 {
				return nil, errors.New("unavailable")
			}
			return map[string]any{
				"calls": calls,
				"count": int64(1<<53 + 1),
				"index": uint64(math.MaxUint64),
				"ratio": 0.75,
				"role":  "Follower",
			}, nil
		}}
		s := newPersistenceSampler(t, cfg, src)
		cancel := runPersistenceSampler(t, s)
		defer cancel()

		// Inspect the file while Run is active, both at startup and after wraparound.
		for pass := 1; pass <= cfg.Capacity+1; pass++ {
			if pass > 1 {
				time.Sleep(s.Interval())
			}
			synctest.Wait()
			want := s.All()
			got := newPersistenceSampler(t, cfg).All()
			if len(want) != min(pass, cfg.Capacity) || !reflect.DeepEqual(got, want) {
				t.Fatalf("pass %d: restored %v, want %v", pass, got, want)
			}
		}
		cancel()
		synctest.Wait()

		// Apply the new sampler's limits, including the time spent offline.
		want := s.All()
		cfg.Capacity = 1
		if got := newPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, want[2:]) {
			t.Fatalf("reduced capacity restored %v", got)
		}
		cfg.Capacity = 3
		cfg.MaxAge = 2 * s.Interval()
		time.Sleep(s.Interval())
		if got := newPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, want[1:]) {
			t.Fatalf("partial expiry restored %v", got)
		}
		time.Sleep(cfg.MaxAge)
		if got := newPersistenceSampler(t, cfg).All(); len(got) != 0 {
			t.Fatalf("restored expired samples: %v", got)
		}
	})
}

func TestSamplerInvalidState(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), NodeID: "node1"}
	encode := func(version int, id string) []byte {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		state := persistedState{Version: version, NodeID: id, Samples: []Sample{{Timestamp: time.Now().UTC()}}}
		if err := gob.NewEncoder(gz).Encode(&state); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	valid := encode(stateVersion, cfg.NodeID)
	badCRC := bytes.Clone(valid)
	badCRC[len(badCRC)-8] ^= 1
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"invalid gzip", []byte("invalid")},
		{"truncated trailer", valid[:len(valid)-1]},
		{"bad checksum", badCRC},
		{"unknown version", encode(stateVersion+1, cfg.NodeID)},
		{"different node", encode(stateVersion, "node2")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(cfg.Dir, stateFile), tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			s := newPersistenceSampler(t, cfg)
			if got := s.All(); len(got) != 0 {
				t.Fatalf("restored invalid history: %v", got)
			}
		})
	}
}

// TestSamplerPersistFailure checks that a failed encode leaves the last
// complete file intact and no temporary file behind.
func TestSamplerPersistFailure(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), Capacity: 1}
	s := newPersistenceSampler(t, cfg)
	s.buffer.add(s.collect())
	if err := s.persist(); err != nil {
		t.Fatal(err)
	}
	want := s.All()
	bad := Sample{
		Timestamp: want[0].Timestamp,
		Values:    map[string]map[string]any{"test": {"unsupported": make(chan int)}},
	}
	s.buffer.add(bad)
	if err := s.persist(); err == nil {
		t.Fatal("persisted a channel")
	}
	if got := newPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, want) {
		t.Fatalf("lost previous samples: %v", got)
	}
	files, err := os.ReadDir(cfg.Dir)
	if err != nil || len(files) != 1 || files[0].Name() != stateFile {
		t.Fatalf("unexpected files: %v, err: %v", files, err)
	}
}

func TestSamplerPersistenceRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A regular file prevents creation of the metrics directory.
		cfg := Config{Dir: filepath.Join(t.TempDir(), "metrics")}
		if err := os.WriteFile(cfg.Dir, nil, 0600); err != nil {
			t.Fatal(err)
		}
		s := newPersistenceSampler(t, cfg)
		cancel := runPersistenceSampler(t, s)
		defer cancel()
		synctest.Wait()
		if len(s.All()) != 1 {
			t.Fatal("failed write prevented sampling")
		}
		if err := fsutil.Remove(cfg.Dir); err != nil {
			t.Fatal(err)
		}
		time.Sleep(s.Interval())
		synctest.Wait()
		if got := newPersistenceSampler(t, cfg).All(); len(got) != 2 || !reflect.DeepEqual(got, s.All()) {
			t.Fatalf("did not recover the full window: %v", got)
		}
	})
}

// TestSamplerConcurrentPersistence encodes HTTP responses while the sampler
// replaces entries in the ring and saves the shared sample maps to disk.
func TestSamplerConcurrentPersistence(t *testing.T) {
	s := newPersistenceSampler(t, Config{Dir: t.TempDir(), Capacity: 3})
	s.buffer.add(s.collect())
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			if _, err := json.Marshal(s.All()); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 10 {
		s.buffer.add(s.collect())
		if err := s.persist(); err != nil {
			t.Error(err)
			break
		}
	}
	wg.Wait()
}

func TestSamplerPersistenceDisabled(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	s := newPersistenceSampler(t, Config{})
	s.buffer.add(s.collect())
	if err := s.persist(); err != nil {
		t.Fatal(err)
	}
	if empty, err := fsutil.DirIsEmpty(dir); err != nil || !empty {
		t.Fatalf("expected no files with empty Dir, err: %v", err)
	}
}

func BenchmarkSamplerPersist(b *testing.B) {
	s := newPersistenceSampler(b, Config{Dir: b.TempDir(), NodeID: "node1"})
	// Approximate a node's registered metrics with 15 namespaces of 15 fields.
	now := time.Now().UTC()
	for i := range DefaultCapacity {
		sample := s.collect()
		sample.Timestamp = now.Add(-time.Duration(DefaultCapacity-1-i) * DefaultInterval)
		for ns := range 15 {
			fields := make(map[string]any, 15)
			for field := range 15 {
				fields[fmt.Sprintf("num_operations_%d", field)] = int64(i * (field + ns))
			}
			sample.Values[fmt.Sprintf("source_%d", ns)] = fields
		}
		s.buffer.add(sample)
	}
	for b.Loop() {
		if err := s.persist(); err != nil {
			b.Fatal(err)
		}
	}
	size, err := fsutil.FileSize(filepath.Join(s.cfg.Dir, stateFile))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(size), "bytes/file")
}

func newPersistenceSampler(t testing.TB, cfg Config, sources ...Source) *Sampler {
	t.Helper()
	s, err := NewSampler(cfg, sources...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func runPersistenceSampler(t *testing.T, s *Sampler) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		if err := s.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	return cancel
}
