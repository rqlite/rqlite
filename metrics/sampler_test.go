package metrics

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"expvar"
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
	"github.com/rqlite/rqlite/v10/internal/rsync"
)

// Test_SamplerConfig checks that NewSampler preserves the node ID, applies
// defaults to zero-valued settings, and rejects a negative sampling interval,
// capacity, or maximum sample age.
func Test_SamplerConfig(t *testing.T) {
	for _, cfg := range []Config{{Interval: -1}, {Capacity: -1}, {MaxAge: -1}} {
		if _, err := NewSampler(cfg); err == nil {
			t.Errorf("NewSampler accepted a negative setting in %+v", cfg)
		}
	}

	s, err := NewSampler(Config{NodeID: "node1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.NodeID(); got != "node1" {
		t.Errorf("node ID = %q, expected node1", got)
	}
	if got := s.Interval(); got != DefaultInterval {
		t.Errorf("default sampling interval = %v, expected %v", got, DefaultInterval)
	}
	if got := len(s.buffer.samples); got != DefaultCapacity {
		t.Errorf("default buffer capacity = %d, expected %d", got, DefaultCapacity)
	}
	if got := s.buffer.maxAge; got != DefaultMaxAge {
		t.Errorf("default maximum sample age = %v, expected %v", got, DefaultMaxAge)
	}
}

// Test_SamplerRegisteredMetrics checks that each sample keeps the original
// readings from each namespace even after the metrics change. The sampler
// must omit unregistered fields and non-finite gauge values.
func Test_SamplerRegisteredMetrics(t *testing.T) {
	m := newTestMap()
	// This counter would lose precision if sampled as a float64.
	const count int64 = 1<<53 + 1
	counter := m.Counter("reads", Count, "Reads.")
	counter.Add(count)
	ratio := m.FloatGauge("ratio", Ratio, "Ratio.")
	ratio.Set(0.75)
	// expvar keeps this gauge registered, so restore a finite value for later tests.
	defer ratio.Set(0)

	// The sampler should skip "extra", which exists only in expvar, and
	// keep the two namespaces' "reads" values separate.
	expvar.Get(m.namespace).(*expvar.Map).Add("extra", 1)
	other := newTestMap()
	gauge := other.Gauge("reads", Count, "Pending reads.")
	gauge.Set(7)
	s, err := NewSampler(Config{})
	if err != nil {
		t.Fatal(err)
	}

	first := s.collect()
	counter.Add(1)
	gauge.Set(0)

	// A non-finite gauge should leave the updated counter readable.
	for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		ratio.Set(invalid)
		values := s.collect().Values[m.namespace]
		if got, ok := values["ratio"]; ok {
			t.Errorf("expected sampler to omit ratio for %v, got %v", invalid, got)
		}
		if got := values["reads"]; got != count+1 {
			t.Errorf("reads with ratio set to %v: got %v, expected %d", invalid, got, count+1)
		}
	}

	// The first sample should still contain the original readings from both namespaces.
	if v := first.Values[m.namespace]; len(v) != 2 || v["reads"] != count || v["ratio"] != 0.75 {
		t.Errorf("initial sample for %s: expected only reads=%d and ratio=0.75, got %v", m.namespace, count, v)
	}
	if got := first.Values[other.namespace]["reads"]; got != int64(7) {
		t.Errorf("initial reads for %s: got %v, expected 7", other.namespace, got)
	}
}

// Test_SamplerCollection checks that sampling starts immediately and repeats
// at the configured interval. It verifies that a failed read affects only
// that source for one pass and that samples expire after collection stops.
func Test_SamplerCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Fail only the second read so the next pass can demonstrate recovery.
		calls := 0
		source := Source{
			Namespace: "flaky",
			Fields:    []Definition{{Name: "calls", Type: Counter, Description: "Times called."}},
			Read: func() (map[string]any, error) {
				calls++
				if calls == 2 {
					return nil, errors.New("unavailable")
				}
				return map[string]any{"calls": calls}, nil
			},
		}
		s, err := NewSampler(Config{})
		if err != nil {
			t.Fatal(err)
		}
		mustRegisterTestSource(t, source)

		// Run should record a sample at startup, before the first tick.
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		first, ok := s.AtOrBefore(start)
		if !ok {
			t.Fatalf("no startup sample found at or before %v", start)
		}
		if !first.Timestamp.Equal(start) {
			t.Fatalf("startup sample timestamp = %v, expected %v", first.Timestamp, start)
		}
		if got := first.Timestamp.Location(); got != time.UTC {
			t.Fatalf("startup sample timestamp location = %v, expected UTC", got)
		}
		if got := first.Values["flaky"]["calls"]; got != 1 {
			t.Fatalf("startup sample: flaky.calls = %v, expected 1", got)
		}

		// The second sample should contain the source error and the runtime
		// readings. The third should contain readings from both sources.
		time.Sleep(2 * DefaultInterval)
		synctest.Wait()
		all := s.All()
		if len(all) != 3 {
			t.Fatalf("got %d samples after two ticks, expected 3 including startup", len(all))
		}
		for i := 1; i < len(all); i++ {
			expected := start.Add(time.Duration(i) * DefaultInterval)
			if !all[i].Timestamp.Equal(expected) {
				t.Errorf("sample at tick %d has timestamp %v, expected %v", i, all[i].Timestamp, expected)
			}
		}
		if got := all[1].Errors["flaky"]; got != "unavailable" {
			t.Errorf("second sample: flaky source error = %q, expected %q", got, "unavailable")
		}
		if got := all[1].Values["flaky"]; got != nil {
			t.Errorf("second sample: expected no values from the failed source, got %v", got)
		}
		if all[1].Values["runtime"] == nil {
			t.Error("second sample: runtime metrics missing when the flaky source failed")
		}
		if got := all[2].Errors; len(got) != 0 {
			t.Errorf("third sample: expected no errors after recovery, got %v", got)
		}
		if got := all[2].Values["flaky"]["calls"]; got != 3 {
			t.Errorf("third sample: flaky.calls = %v, expected 3", got)
		}

		// After cancellation the read count should stay fixed as samples expire.
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(DefaultMaxAge + time.Nanosecond)
		if calls != 3 {
			t.Errorf("source read count after cancellation = %d, expected 3", calls)
		}
		if got := len(s.All()); got != 0 {
			t.Errorf("sampler retained %d samples after expiry, expected 0", got)
		}
	})
}

// Test_SamplerBlockedSource checks that missed ticks and concurrent calls to
// Run cannot start another pass while a source is blocked. Cancellation must
// let the active pass finish and save its sample with the original start time.
func Test_SamplerBlockedSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Hold the second read open while the first sample remains available.
		entered, release := make(chan struct{}), make(chan struct{})
		calls := 0
		slow := Source{
			Namespace: "slow",
			Fields:    []Definition{{Name: "pass", Type: Counter}},
			Read: func() (map[string]any, error) {
				calls++
				if calls == 2 {
					close(entered)
					<-release
				}
				return map[string]any{"pass": calls}, nil
			},
		}
		mustRegisterTestSource(t, slow)
		cfg := Config{Dir: t.TempDir(), Interval: time.Second, Capacity: 1}
		s := mustNewPersistenceSampler(t, cfg)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		// Start sampling.
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		<-entered
		started := time.Now()

		// Neither missed ticks nor a second Run should start another read while
		// the second read is being blocked.
		time.Sleep(3 * s.Interval())
		if err := s.Run(ctx); !errors.Is(err, rsync.ErrCASConflict) {
			t.Errorf("overlapping Run returned %v, expected a CAS conflict", err)
		}
		if calls != 2 {
			t.Errorf("source read count while the second read was blocked = %d, expected 2", calls)
		}
		if got := s.All(); len(got) != 1 || got[0].Values["slow"]["pass"] != 1 {
			t.Errorf("expected only the first completed sample while the second read was blocked, got %v", got)
		}

		// Cancel mid-read. The final sample should keep the time the read started.
		cancel()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := s.All(); len(got) != 1 || got[0].Values["slow"]["pass"] != 2 {
			t.Errorf("expected only the second sample after cancellation, got %v", got)
		} else if !got[0].Timestamp.Equal(started) {
			t.Errorf("final sample timestamp = %v, expected the read start time %v", got[0].Timestamp, started)
		}
		// Check that the original sampler's in-memory history matches the
		// history restored by a new sampler with the same configuration.
		if got := mustNewPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, s.All()) {
			t.Errorf("did not persist the last pass on shutdown: %v", got)
		}

		// Check that the sampler accepts another Run after shutdown.
		// The canceled context lets it return without collecting a sample.
		if err := s.Run(ctx); err != nil {
			t.Fatalf("Run after shutdown: %v", err)
		}
	})
}

// Test_SamplerPersistOnStop checks that the sampler waits until shutdown
// to save its history. A new sampler should restore the startup sample
// and the sample collected one interval later.
func Test_SamplerPersistOnStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Config{Dir: t.TempDir()}
		s := mustNewPersistenceSampler(t, cfg)
		stop := mustRunPersistenceSampler(t, s)
		defer stop()

		time.Sleep(s.Interval())
		synctest.Wait()
		if _, err := os.Stat(filepath.Join(cfg.Dir, stateFile)); err == nil {
			t.Fatal("sampler created the history file before shutdown")
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed to check for the history file before shutdown: %v", err)
		}

		stop()
		if got := mustNewPersistenceSampler(t, cfg).All(); len(got) != 2 || !reflect.DeepEqual(got, s.All()) {
			t.Fatalf("did not restore both samples: %v", got)
		}
	})
}

// Test_SamplerRestart checks that the retained samples survive a restart
// after the ring wraps, preserving source errors and large integers exactly.
// It also verifies that restore applies the new capacity and age limits.
func Test_SamplerRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Config{Dir: filepath.Join(t.TempDir(), "metrics"), NodeID: "node1", Capacity: 3}
		calls := 0
		src := Source{
			Namespace: "test",
			Fields: []Definition{
				{Name: "calls", Type: Counter},
				{Name: "count", Type: Counter},
				{Name: "index", Type: Gauge},
				{Name: "ratio", Type: Gauge},
				{Name: "role", Type: Info},
			},
			Read: func() (map[string]any, error) {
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
			},
		}
		mustRegisterTestSource(t, src)
		s := mustNewPersistenceSampler(t, cfg)
		stop := mustRunPersistenceSampler(t, s)
		defer stop()

		// The startup sample fills the first slot. After three intervals
		// it should have been replaced, leaving samples 2, 3, and 4.
		time.Sleep(time.Duration(cfg.Capacity) * s.Interval())
		synctest.Wait()
		stop()
		expected := s.All()
		if calls != cfg.Capacity+1 || len(expected) != cfg.Capacity {
			t.Fatalf("expected a full ring after wraparound, got %d samples after %d passes", len(expected), calls)
		}
		if got := mustNewPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, expected) {
			t.Fatalf("restored samples after ring buffer wraparound: got %v, expected %v", got, expected)
		}

		// With room for one sample, restore only the newest reading.
		cfg.Capacity = 1
		if got := mustNewPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, expected[2:]) {
			t.Fatalf("expected only the newest sample after reducing capacity to 1, got %v", got)
		}
		// Time offline counts toward sample age. After one interval only
		// the two newest samples should still be within the age limit.
		cfg.Capacity = 3
		cfg.MaxAge = 2 * s.Interval()
		time.Sleep(s.Interval())
		if got := mustNewPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, expected[1:]) {
			t.Fatalf("expected only the two unexpired samples after restart, got %v", got)
		}
		time.Sleep(cfg.MaxAge)
		if got := mustNewPersistenceSampler(t, cfg).All(); len(got) != 0 {
			t.Fatalf("restored expired samples: %v", got)
		}
	})
}

// Test_SamplerRestartAfterClockRollback checks that a restart with a corrected
// clock restores valid history and immediately accepts new samples.
func Test_SamplerRestartAfterClockRollback(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), NodeID: "node1", Capacity: 2}
	var valid time.Time
	synctest.Test(t, func(t *testing.T) {
		s := mustNewPersistenceSampler(t, cfg)
		valid = time.Now().UTC()
		s.buffer.add(Sample{Timestamp: valid})
		time.Sleep(time.Minute)
		s.buffer.add(Sample{Timestamp: time.Now().UTC()})
		if err := s.persist(); err != nil {
			t.Fatal(err)
		}
	})

	// The second clock starts at the same instant as the first. Restart
	// halfway between the two saved samples.
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(30 * time.Second)
		s := mustNewPersistenceSampler(t, cfg)
		if got := s.All(); len(got) != 1 || !got[0].Timestamp.Equal(valid) {
			t.Fatalf("expected only the saved sample at %v, got %v", valid, got)
		}
		stop := mustRunPersistenceSampler(t, s)
		synctest.Wait()
		stop()
		if got, ok := s.AtOrBefore(time.Now()); !ok || !got.Timestamp.Equal(time.Now()) {
			t.Fatalf("expected a new sample at %v, got %v", time.Now(), got.Timestamp)
		}
	})
}

// Test_SamplerInvalidState checks that the sampler starts with an empty
// history if the saved file is corrupt, uses an unsupported format version,
// or belongs to another node.
func Test_SamplerInvalidState(t *testing.T) {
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
			s := mustNewPersistenceSampler(t, cfg)
			if got := s.All(); len(got) != 0 {
				t.Fatalf("restored invalid history: %v", got)
			}
		})
	}
}

// Test_SamplerPersistFailure checks that if a sample cannot be encoded,
// the previous history remains readable and no temporary file is left behind.
func Test_SamplerPersistFailure(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), Capacity: 1}
	s := mustNewPersistenceSampler(t, cfg)
	s.buffer.add(s.collect())
	if err := s.persist(); err != nil {
		t.Fatal(err)
	}
	expected := s.All()
	bad := Sample{
		Timestamp: expected[0].Timestamp,
		Values:    map[string]map[string]any{"test": {"unsupported": make(chan int)}},
	}
	s.buffer.add(bad)
	if err := s.persist(); err == nil {
		t.Fatal("expected persistence to fail for a sample containing a channel")
	}
	if got := mustNewPersistenceSampler(t, cfg).All(); !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected previously saved samples %v after failed persistence, got %v", expected, got)
	}
	files, err := os.ReadDir(cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Name() != stateFile {
		t.Fatalf("expected only %s after failed persistence, got %v", stateFile, files)
	}
}

// Test_SamplerPersistenceRecovery checks that sampling starts even when
// the history directory is unavailable. If storage recovers before shutdown,
// the next sampler must restore the full window.
func Test_SamplerPersistenceRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Put a file where the history directory should be so that
		// the sampler cannot read any saved history at startup.
		cfg := Config{Dir: filepath.Join(t.TempDir(), "metrics")}
		if err := os.WriteFile(cfg.Dir, nil, 0600); err != nil {
			t.Fatal(err)
		}
		s := mustNewPersistenceSampler(t, cfg)
		stop := mustRunPersistenceSampler(t, s)
		defer stop()

		synctest.Wait()
		if got := len(s.All()); got != 1 {
			t.Fatalf("expected one sample despite the failed restore, got %d", got)
		}
		// Make storage available again. Shutdown should save both the
		// sample collected during the outage and the one collected after it.
		if err := fsutil.Remove(cfg.Dir); err != nil {
			t.Fatal(err)
		}

		time.Sleep(s.Interval())
		synctest.Wait()
		stop()
		if got := mustNewPersistenceSampler(t, cfg).All(); len(got) != 2 || !reflect.DeepEqual(got, s.All()) {
			t.Fatalf("expected both samples to be restored after storage recovered, got %v", got)
		}
	})
}

// Test_SamplerConcurrentPersistence checks that readers can encode samples
// as JSON while the sampler replaces entries in the ring and saves them to disk.
func Test_SamplerConcurrentPersistence(t *testing.T) {
	s := mustNewPersistenceSampler(t, Config{Dir: t.TempDir(), Capacity: 3})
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

// BenchmarkSamplerPersist measures the time to save a full sample window
// and reports the size of the compressed history file.
func BenchmarkSamplerPersist(b *testing.B) {
	s := mustNewPersistenceSampler(b, Config{Dir: b.TempDir(), NodeID: "node1"})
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

func mustNewPersistenceSampler(t testing.TB, cfg Config) *Sampler {
	t.Helper()
	s, err := NewSampler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// mustRunPersistenceSampler starts sampling in the background. The returned
// function cancels sampling and waits for Run to finish saving history.
func mustRunPersistenceSampler(t *testing.T, s *Sampler) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
