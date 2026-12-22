package metrics

import (
	"context"
	"errors"
	"expvar"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestSamplerConfig(t *testing.T) {
	for _, cfg := range []Config{{Interval: -1}, {Capacity: -1}, {MaxAge: -1}} {
		if _, err := NewSampler(cfg); err == nil {
			t.Errorf("accepted invalid config %+v", cfg)
		}
	}
	s, err := NewSampler(Config{NodeID: "node1"})
	if err != nil {
		t.Fatal(err)
	}
	if s.NodeID() != "node1" || s.Interval() != 10*time.Second || len(s.buffer.samples) != 90 || s.buffer.maxAge != 15*time.Minute {
		t.Fatalf("unexpected sampler config %+v", s.cfg)
	}
	read := func() (map[string]any, error) { return nil, nil }
	existing := newTestMap()
	existing.Counter("test", Count, "Test counter.")
	for _, src := range []Source{{Read: read}, {Namespace: "nil"}, {Namespace: existing.namespace, Read: read}, {Namespace: "runtime", Read: read}} {
		if _, err := NewSampler(Config{}, src); err == nil {
			t.Errorf("accepted invalid source %q", src.Namespace)
		}
	}
}

func TestSamplerRegisteredMetrics(t *testing.T) {
	m := newTestMap()
	const count int64 = 1<<53 + 1
	counter := m.Counter("reads", Count, "Reads.")
	counter.Add(count)
	ratio := m.FloatGauge("ratio", Ratio, "Ratio.")
	ratio.Set(0.75)
	defer ratio.Set(0)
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
	for _, invalid := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		ratio.Set(invalid)
		values := s.collect().Values[m.namespace]
		if _, ok := values["ratio"]; ok || values["reads"] != count+1 {
			t.Fatalf("invalid float affected other fields: %v", values)
		}
	}
	if v := first.Values[m.namespace]; len(v) != 2 || v["reads"] != count || v["ratio"] != 0.75 || first.Values[other.namespace]["reads"] != int64(7) {
		t.Fatalf("unexpected initial sample: %v", first.Values)
	}
}

func TestSamplerCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		if first, ok := s.AtOrBefore(start); !ok || !first.Timestamp.Equal(start) || first.Timestamp.Location() != time.UTC || first.Values["flaky"]["calls"] != 1 {
			t.Fatalf("unexpected startup sample: %+v", first)
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		all := s.All()
		if len(all) != 3 || !all[1].Timestamp.Equal(start.Add(10*time.Second)) || !all[2].Timestamp.Equal(start.Add(20*time.Second)) {
			t.Fatalf("unexpected collection times: %v", all)
		}
		if all[1].Errors["flaky"] != "unavailable" || all[1].Values["flaky"] != nil || all[1].Values["runtime"] == nil {
			t.Fatalf("failed source: %+v", all[1])
		}
		if len(all[2].Errors) != 0 || all[2].Values["flaky"]["calls"] != 3 {
			t.Fatalf("recovered source: %+v", all[2])
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(15*time.Minute + time.Nanosecond)
		if calls != 3 || len(s.All()) != 0 {
			t.Fatal("expected collection to stop and samples to expire")
		}
	})
}

func TestSamplerBlockedSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
		time.Sleep(3 * time.Second)
		if err := s.Run(ctx); err == nil {
			t.Error("overlapping Run succeeded")
		}
		if got := s.All(); calls != 2 || len(got) != 1 || got[0].Values["slow"]["pass"] != 1 {
			t.Errorf("blocked source affected completed samples: %v", got)
		}
		cancel()
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := s.All(); len(got) != 1 || !got[0].Timestamp.Equal(started) || got[0].Values["slow"]["pass"] != 2 {
			t.Errorf("in-progress pass did not finish with its start time: %+v", got)
		}
	})
}
