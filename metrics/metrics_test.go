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

// Test_Declarations checks that the registry records each metric's type,
// unit, and description and shares the metric with expvar. After Reset,
// the values must be zero and expvar must still reflect subsequent updates.
func Test_Declarations(t *testing.T) {
	m := newTestMap()
	counter := m.Counter("received", Bytes, "Bytes received.")
	gauge := m.Gauge("pending", Count, "Pending requests.")
	ratio := m.FloatGauge("compression", Ratio, "Compression ratio.")
	const count int64 = 1<<53 + 1
	counter.Add(count)
	gauge.Set(5)
	gauge.Add(-1)
	ratio.Set(0.75)

	expected := map[Definition]expvar.Var{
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
	if !maps.Equal(got, expected) {
		t.Fatalf("registered metrics = %v, expected %v", got, expected)
	}
	published := expvar.Get(m.namespace).(*expvar.Map)
	for def, handle := range expected {
		if published.Get(def.Name) != handle {
			t.Errorf("expvar and the registry do not share the same handle for %q", def.Name)
		}
	}
	if counter.Value() != count || gauge.Value() != 4 || ratio.Value() != 0.75 {
		t.Fatalf("expected received=%d, pending=4 and compression=0.75, got %s", count, published)
	}
	m.Reset()
	if counter.Value() != 0 || gauge.Value() != 0 || ratio.Value() != 0 {
		t.Fatalf("expected all metric values to be zero after Reset, got %s", published)
	}
	counter.Add(1)
	if published.Get("received").(*expvar.Int).Value() != 1 {
		t.Fatal("reset detached the counter from expvar")
	}
}

// Test_RegisterSourceInvalid checks that a source needs a namespace and a
// read function. Registration must fail if a metric map or another source
// already uses the namespace.
func Test_RegisterSourceInvalid(t *testing.T) {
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
			t.Errorf("RegisterSource accepted an invalid source with namespace %q", src.Namespace)
		}
	}
}

// Test_RegisterSource checks that an existing sampler picks up a new source
// and drops it after unregistration. Changes to the caller's field slice
// must leave the registered definitions intact.
func Test_RegisterSource(t *testing.T) {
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
	unregister := mustRegisterTestSource(t, src)
	// Editing the original definition must leave the registered name intact.
	src.Fields[0].Name = "changed"
	expected := Definition{Namespace: "local", Name: "index", Type: Gauge}
	if !slices.Contains(s.Definitions(), expected) {
		t.Fatalf("sampler missing registered definition %+v", expected)
	}
	if got := s.collect().Values["local"]["index"]; got != uint64(42) {
		t.Fatalf("local.index after registration: got %v (%T), expected uint64(42)", got, got)
	}
	unregister()
	if slices.Contains(s.Definitions(), expected) {
		t.Fatalf("sampler retained unregistered definition %+v", expected)
	}
	if got := s.collect().Values["local"]; got != nil {
		t.Fatalf("sampler collected values from unregistered source local: %v", got)
	}
}

// Test_Collect checks that Collect preserves large integer counters exactly
// and passes infinite gauge values through to the caller.
func Test_Collect(t *testing.T) {
	m := newTestMap()
	const count int64 = 1<<53 + 1
	m.Counter("reads", Count, "Reads.").Add(count)
	// Collect must preserve infinity even though JSON cannot represent it.
	ratio := m.FloatGauge("ratio", Ratio, "Ratio.")
	ratio.Set(math.Inf(1))
	defer ratio.Set(0)

	got := make(map[string]any)
	errs := Collect(func(d Definition, value any) {
		if d.Namespace == m.namespace {
			got[d.Name] = value
		}
	})
	if errs != nil {
		t.Fatalf("expected Collect to return no errors, got %v", errs)
	}
	if v := got["reads"]; v != count {
		t.Errorf("collected reads = %v (%T), expected int64(%d)", v, v, count)
	}
	if v := got["ratio"]; v != math.Inf(1) {
		t.Errorf("collected ratio = %v, expected +Inf", v)
	}
}

// Test_CollectSources checks that an error from one source is reported under
// its namespace and leaves the other source's readings available. Collect
// must read that source once and skip missing or undeclared fields.
func Test_CollectSources(t *testing.T) {
	mustRegisterTestSource(t, Source{
		Namespace: "failed",
		Fields:    []Definition{{Name: "count", Type: Counter}},
		Read:      func() (map[string]any, error) { return nil, errors.New("unavailable") },
	})
	reads := 0
	mustRegisterTestSource(t, Source{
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
	if reads != 1 {
		t.Errorf("Collect read the local source %d times, expected 1", reads)
	}
	if expected := map[string]string{"failed": "unavailable"}; !maps.Equal(errs, expected) {
		t.Errorf("source errors = %v, expected %v", errs, expected)
	}
	expected := map[Definition]any{
		{Namespace: "local", Name: "log.index", Type: Gauge, Description: "Last index."}: uint64(math.MaxUint64),
		{Namespace: "local", Name: "role", Type: Info}:                                   "Leader",
	}
	if !maps.Equal(got, expected) {
		t.Fatalf("collected %v, expected %v", got, expected)
	}
}

// Test_DurationSet checks that Set records the same duration in whole
// milliseconds or microseconds according to each gauge's declared unit.
func Test_DurationSet(t *testing.T) {
	m := newTestMap()
	ms := m.Duration("coarse", time.Millisecond, "Coarse duration.")
	us := m.Duration("fine", time.Microsecond, "Fine duration.")
	const elapsed = 1_234_567 * time.Nanosecond
	ms.Set(elapsed)
	us.Set(elapsed)

	got := make(map[string]int64)
	Do(func(d Definition, v expvar.Var) {
		if d.Namespace == m.namespace {
			if d.Type != Gauge {
				t.Errorf("duration %s has type %s, expected %s", d.Name, d.Type, Gauge)
			}
			got[d.Unit] = v.(*expvar.Int).Value()
		}
	})
	expected := map[string]int64{"ms": 1, "us": 1234}
	if !maps.Equal(got, expected) {
		t.Fatalf("duration values by unit: got %v, expected %v", got, expected)
	}
}

// Test_DurationSince checks that Since records the time elapsed between
// the supplied start time and the call to Since.
func Test_DurationSince(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newTestMap()
		d := m.Duration("elapsed", time.Millisecond, "Elapsed time.")
		start := time.Now()
		time.Sleep(5 * time.Millisecond)
		d.Since(start)

		if got := d.value.Value(); got != 5 {
			t.Fatalf("Since recorded %d ms, expected 5 ms", got)
		}
	})
}

// Test_DuplicateMetric checks that declaring a gauge with the same name
// as a counter in the same namespace causes a panic.
func Test_DuplicateMetric(t *testing.T) {
	m := newTestMap()
	m.Counter("requests", Count, "Requests.")
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic when declaring a gauge with an existing counter name")
		}
	}()
	m.Gauge("requests", Count, "Requests.")
}

var testMapID atomic.Uint64

// newTestMap uses a fresh namespace because expvar registrations survive
// repeated test runs in the same process.
func newTestMap() *Map {
	return NewMap(fmt.Sprintf("test.metrics.%d", testMapID.Add(1)))
}

// mustRegisterTestSource registers src for the duration of the test.
// Call the returned function to unregister it before test cleanup.
func mustRegisterTestSource(t *testing.T, src Source) func() {
	t.Helper()
	unregister, err := RegisterSource(src)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unregister)
	return unregister
}
