package metrics

import "testing"

func TestRuntimeMetrics(t *testing.T) {
	s, err := NewSampler(Config{})
	if err != nil {
		t.Fatal(err)
	}
	sample := s.collect()
	fields := sample.Values["runtime"]
	if len(fields) != 11 {
		t.Fatalf("got %d runtime fields, want 11, errors: %v", len(fields), sample.Errors)
	}
	count := 0
	for _, d := range s.Definitions() {
		if d.Namespace != "runtime" {
			continue
		}
		count++
		if _, ok := sample.Values[d.Namespace][d.Name]; !ok {
			t.Errorf("missing runtime metric %q", d.Name)
		}
	}
	if count != len(fields) {
		t.Errorf("got %d definitions for %d runtime fields", count, len(fields))
	}
	heap, heapOK := fields["memstats.HeapAlloc"].(uint64)
	total, totalOK := fields["memstats.TotalAlloc"].(uint64)
	if !heapOK || !totalOK || heap == 0 || total < heap {
		t.Fatalf("unexpected memory measurements: %v", fields)
	}
	for _, name := range []string{"num_cpu", "num_goroutine", "GOMAXPROCS"} {
		if v, ok := fields[name].(int); !ok || v < 1 {
			t.Errorf("unexpected runtime value %s: %v", name, fields[name])
		}
	}
}
