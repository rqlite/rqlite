package metrics

import (
	"context"
	"errors"
	"expvar"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rsync"
)

// TestSamplerConfig checks sampling defaults and rejects invalid limits and sources.
func TestSamplerConfig(t *testing.T) {
	// Negative limits are invalid, but zero selects the defaults.
	for _, cfg := range []Config{{Interval: -1}, {Capacity: -1}, {MaxAge: -1}} {
		if _, err := NewSampler(cfg); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}

	s, err := NewSampler(Config{NodeID: "node1"})
	if err != nil {
		t.Fatal(err)
	}
	if s.NodeID() != "node1" || s.Interval() != DefaultInterval ||
		len(s.buffer.samples) != DefaultCapacity || s.buffer.maxAge != DefaultMaxAge {
		t.Fatalf("unexpected sampler config %+v", s.cfg)
	}

	// Register a counter so its namespace is already taken when the sampler starts.
	existing := newTestMap()
	existing.Counter("test", Count, "Test counter.")
	read := func() (map[string]any, error) { return nil, nil }
	for _, src := range []Source{
		{Read: read},       // Missing namespace.
		{Namespace: "nil"}, // Missing read function.
		{Namespace: existing.namespace, Read: read}, // Conflicts with the registered counter.
		{Namespace: "runtime", Read: read},          // Conflicts with the built-in runtime source.
	} {
		if _, err := NewSampler(Config{}, src); err == nil {
			t.Errorf("accepted invalid source %q", src.Namespace)
		}
	}
}

// TestSamplerRegisteredMetrics checks that each sample preserves registered
// values by namespace and skips unregistered fields and non-finite floats.
func TestSamplerRegisteredMetrics(t *testing.T) {
	m := newTestMap()
	// This counter would lose precision if sampled as a float64.
	const count int64 = 1<<53 + 1
	counter := m.Counter("reads", Count, "Reads.")
	counter.Add(count)
	ratio := m.FloatGauge("ratio", Ratio, "Ratio.")
	ratio.Set(0.75)
	// expvar keeps this gauge registered, so restore a finite value for later tests.
	defer ratio.Set(0)

	// Only registered fields should appear, with a distinct "reads" value per namespace.
	expvar.Get(m.namespace).(*expvar.Map).Add("extra", 1)
	other := newTestMap()
	gauge := other.Gauge("reads", Count, "Pending reads.")
	gauge.Set(7)
	s, err := NewSampler(Config{})
	if err != nil {
		t.Fatal(err)
	}

	// Later updates must leave the first sample unchanged.
	first := s.collect()
	counter.Add(1)
	gauge.Set(0)

	// A non-finite gauge should leave the updated counter readable.
	for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		ratio.Set(invalid)
		values := s.collect().Values[m.namespace]
		if _, ok := values["ratio"]; ok || values["reads"] != count+1 {
			t.Fatalf("invalid float affected other fields: %v", values)
		}
	}

	// The first sample should still contain the original readings from both namespaces.
	if v := first.Values[m.namespace]; len(v) != 2 || v["reads"] != count || v["ratio"] != 0.75 || first.Values[other.namespace]["reads"] != int64(7) {
		t.Fatalf("unexpected initial sample: %v", first.Values)
	}
}

// TestSamplerCollection checks the sampling schedule, recovery from a
// failed read, and expiry after collection stops.
func TestSamplerCollection(t *testing.T) {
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
		s, err := NewSampler(Config{}, source)
		if err != nil {
			t.Fatal(err)
		}

		// Run should record a sample at startup, before the first tick.
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		if first, ok := s.AtOrBefore(start); !ok || !first.Timestamp.Equal(start) || first.Timestamp.Location() != time.UTC || first.Values["flaky"]["calls"] != 1 {
			t.Fatalf("unexpected startup sample: %+v", first)
		}

		// Advance two ticks and check that the failed read affected only its own pass.
		time.Sleep(2 * DefaultInterval)
		synctest.Wait()
		all := s.All()
		if len(all) != 3 || !all[1].Timestamp.Equal(start.Add(DefaultInterval)) || !all[2].Timestamp.Equal(start.Add(2*DefaultInterval)) {
			t.Fatalf("unexpected collection times: %v", all)
		}
		if all[1].Errors["flaky"] != "unavailable" || all[1].Values["flaky"] != nil || all[1].Values["runtime"] == nil {
			t.Fatalf("failed source: %+v", all[1])
		}
		if len(all[2].Errors) != 0 || all[2].Values["flaky"]["calls"] != 3 {
			t.Fatalf("recovered source: %+v", all[2])
		}

		// Samples must still expire after the ticker stops.
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(DefaultMaxAge + time.Nanosecond)
		if calls != 3 || len(s.All()) != 0 {
			t.Fatal("expected collection to stop and samples to expire")
		}
	})
}

// TestSamplerBlockedSource checks that a slow read never overlaps another
// pass and that cancellation lets the active pass finish.
func TestSamplerBlockedSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Hold the second read open while the first sample remains available.
		entered, release := make(chan struct{}), make(chan struct{})
		calls := 0
		slow := Source{Namespace: "slow", Read: func() (map[string]any, error) {
			calls++
			if calls == 2 {
				close(entered)
				<-release
			}
			return map[string]any{"pass": calls}, nil
		}}
		s, err := NewSampler(Config{Interval: time.Second, Capacity: 1}, slow)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		<-entered
		started := time.Now()

		// Neither missed ticks nor a second Run should start another read.
		time.Sleep(3 * s.Interval())
		if err := s.Run(ctx); !errors.Is(err, rsync.ErrCASConflict) {
			t.Errorf("overlapping Run returned %v, want a CAS conflict", err)
		}
		if got := s.All(); calls != 2 || len(got) != 1 || got[0].Values["slow"]["pass"] != 1 {
			t.Errorf("blocked source affected completed samples: %v", got)
		}

		// Cancel mid-read. The final sample should keep the time the read started.
		cancel()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := s.All(); len(got) != 1 || !got[0].Timestamp.Equal(started) || got[0].Values["slow"]["pass"] != 2 {
			t.Errorf("in-progress pass did not finish with its start time: %+v", got)
		}

		// Reuse the canceled context to check that Run released the guard.
		if err := s.Run(ctx); err != nil {
			t.Fatalf("Run after shutdown: %v", err)
		}
	})
}
