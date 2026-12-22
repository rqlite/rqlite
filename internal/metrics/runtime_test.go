package metrics

import (
	"strings"
	"testing"
)

func TestRuntimeMetrics(t *testing.T) {
	s, err := NewSampler(Config{})
	if err != nil {
		t.Fatal(err)
	}
	first := s.collect()
	fields := first.Values["runtime"]
	mem, ok := fields["memstats"].(map[string]uint64)
	if !ok || len(mem) != 8 || mem["HeapAlloc"] == 0 || mem["TotalAlloc"] < mem["HeapAlloc"] {
		t.Fatalf("unexpected memory measurements: %v, errors: %v", fields, first.Errors)
	}
	for _, name := range []string{"num_cpu", "num_goroutine", "GOMAXPROCS"} {
		if v, ok := fields[name].(int); !ok || v < 1 {
			t.Errorf("unexpected runtime value %s: %v", name, fields[name])
		}
	}
	count := 0
	for _, d := range s.Definitions() {
		if d.Namespace != "runtime" {
			continue
		}
		count++
		if key, ok := strings.CutPrefix(d.Name, "memstats."); ok {
			if _, ok := mem[key]; !ok {
				t.Errorf("missing memory metric %s", key)
			}
		} else if _, ok := fields[d.Name]; !ok {
			t.Errorf("missing runtime metric %s", d.Name)
		}
	}
	if count != 11 {
		t.Errorf("got %d runtime definitions, want 11", count)
	}
}
