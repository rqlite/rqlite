package metrics

import (
	"errors"
	"expvar"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestDeclarations(t *testing.T) {
	m := newTestMap()
	counter := m.Counter("received", Bytes, "Bytes received.")
	gauge := m.Gauge("pending", Count, "Pending requests.")
	ratio := m.FloatGauge("compression", Ratio, "Compression ratio.")
	counter.Add(1<<53 + 1)
	gauge.Set(5)
	gauge.Add(-1)
	ratio.Set(0.75)

	want := map[Definition]expvar.Var{
		{m.namespace, "received", Counter, "By", "Bytes received."}:    counter,
		{m.namespace, "pending", Gauge, "", "Pending requests."}:       gauge,
		{m.namespace, "compression", Gauge, "1", "Compression ratio."}: ratio,
	}
	got := make(map[Definition]expvar.Var)
	Do(func(d Definition, v expvar.Var) {
		if d.Namespace == m.namespace {
			got[d] = v
		}
	})
	if !maps.Equal(got, want) {
		t.Fatalf("registered metrics = %v, want %v", got, want)
	}
	published := expvar.Get(m.namespace).(*expvar.Map)
	for def, handle := range want {
		if published.Get(def.Name) != handle {
			t.Errorf("expvar and registry have different values for %s", def.Name)
		}
	}
	if counter.Value() != 1<<53+1 || gauge.Value() != 4 || ratio.Value() != 0.75 {
		t.Fatalf("unexpected values: %s", published)
	}
	m.Reset()
	if counter.Value() != 0 || gauge.Value() != 0 || ratio.Value() != 0 {
		t.Fatalf("values after reset: %s", published)
	}
	counter.Add(1)
	if published.Get("received").(*expvar.Int).Value() != 1 {
		t.Fatal("reset detached the counter from expvar")
	}
}

func TestRegisterSourceInvalid(t *testing.T) {
	read := func() (map[string]any, error) { return nil, nil }
	fields := []Definition{{Name: "count", Type: Counter}}
	for _, src := range []Source{
		{Fields: fields, Read: read},
		{Namespace: "nil", Fields: fields},
		{Namespace: newTestMap().namespace, Fields: fields, Read: read},
		{Namespace: "runtime", Fields: fields, Read: read},
	} {
		if unregister, err := RegisterSource(src); err == nil {
			unregister()
			t.Errorf("accepted invalid source %q", src.Namespace)
		}
	}
}

func TestRegisterSource(t *testing.T) {
	s, err := NewSampler(Config{})
	if err != nil {
		t.Fatal(err)
	}
	src := Source{
		Namespace: "local",
		Fields:    []Definition{{Name: "index", Type: Gauge}},
		Read: func() (map[string]any, error) {
			return map[string]any{"index": uint64(42)}, nil
		},
	}
	unregister := registerTestSource(t, src)
	src.Fields[0].Name = "changed"
	want := Definition{Namespace: "local", Name: "index", Type: Gauge}
	if !slices.Contains(s.Definitions(), want) || s.collect().Values["local"]["index"] != uint64(42) {
		t.Fatal("sampler did not discover the registered source")
	}
	unregister()
	if slices.Contains(s.Definitions(), want) || s.collect().Values["local"] != nil {
		t.Fatal("sampler retained an unregistered source")
	}
}

func TestCollect(t *testing.T) {
	m := newTestMap()
	const count int64 = 1<<53 + 1
	m.Counter("reads", Count, "Reads.").Add(count)
	// Filtering for JSON is the sampler's responsibility.
	ratio := m.FloatGauge("ratio", Ratio, "Ratio.")
	ratio.Set(math.Inf(1))
	defer ratio.Set(0)

	got := make(map[string]any)
	errs := Collect(func(d Definition, value any) {
		if d.Namespace == m.namespace {
			got[d.Name] = value
		}
	})
	if errs != nil || got["reads"] != count || got["ratio"] != math.Inf(1) {
		t.Fatalf("collected %v, errors %v", got, errs)
	}
}

func TestCollectSources(t *testing.T) {
	registerTestSource(t, Source{
		Namespace: "failed",
		Fields:    []Definition{{Name: "count", Type: Counter}},
		Read:      func() (map[string]any, error) { return nil, errors.New("unavailable") },
	})
	reads := 0
	registerTestSource(t, Source{
		Namespace: "local",
		Fields: []Definition{
			{Name: "log.index", Type: Gauge, Description: "Last index."},
			{Name: "role", Type: Info},
			{Name: "missing", Type: Gauge},
		},
		Read: func() (map[string]any, error) {
			reads++
			return map[string]any{"log.index": uint64(math.MaxUint64), "role": "Leader", "extra": 1}, nil
		},
	})

	got := make(map[Definition]any)
	errs := Collect(func(d Definition, value any) {
		if d.Namespace == "local" || d.Namespace == "failed" {
			got[d] = value
		}
	})
	if reads != 1 || !maps.Equal(errs, map[string]string{"failed": "unavailable"}) {
		t.Fatalf("reads = %d, errors = %v", reads, errs)
	}
	want := map[Definition]any{
		{Namespace: "local", Name: "log.index", Type: Gauge, Description: "Last index."}: uint64(math.MaxUint64),
		{Namespace: "local", Name: "role", Type: Info}:                                   "Leader",
	}
	if !maps.Equal(got, want) {
		t.Fatalf("collected %v, want %v", got, want)
	}
}

func TestDuration(t *testing.T) {
	m := newTestMap()
	ms := m.Duration("coarse", time.Millisecond, "Coarse duration.")
	us := m.Duration("fine", time.Microsecond, "Fine duration.")
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		const elapsed = 1234567 * time.Nanosecond
		time.Sleep(elapsed)
		ms.Since(start)
		us.Set(elapsed)
	})
	got := make(map[string]int64)
	Do(func(d Definition, v expvar.Var) {
		if d.Namespace == m.namespace {
			if d.Type != Gauge {
				t.Errorf("duration %s has type %s", d.Name, d.Type)
			}
			got[d.Unit] = v.(*expvar.Int).Value()
		}
	})
	if !maps.Equal(got, map[string]int64{"ms": 1, "us": 1234}) {
		t.Fatalf("duration values by unit: %v", got)
	}
}

func TestDuplicateMetric(t *testing.T) {
	m := newTestMap()
	m.Counter("requests", Count, "Requests.")
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate metric accepted")
		}
	}()
	m.Gauge("requests", Count, "Requests.")
}

// Expvar names persist between repeated runs of a test in the same process.
var testMapID atomic.Uint64

func newTestMap() *Map {
	return NewMap(fmt.Sprintf("test.metrics.%d", testMapID.Add(1)))
}

func registerTestSource(t *testing.T, src Source) func() {
	t.Helper()
	unregister, err := RegisterSource(src)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unregister)
	return unregister
}
