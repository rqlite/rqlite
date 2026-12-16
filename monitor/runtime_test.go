package monitor

import (
	"strings"
	"testing"
)

func TestRuntimeStats(t *testing.T) {
	stats, err := RuntimeStats()
	if err != nil {
		t.Fatal(err)
	}
	mem, ok := stats["memstats"].(map[string]uint64)
	if !ok {
		t.Fatalf("expected scalar memory metrics, got %T", stats["memstats"])
	}
	if mem["HeapAlloc"] == 0 || mem["TotalAlloc"] < mem["HeapAlloc"] {
		t.Fatalf("unexpected heap measurements: %v", mem)
	}
	if _, ok := mem["NumGC"]; !ok {
		t.Fatal("missing GC count")
	}

	const prefix = "runtime.memstats."
	for field := range mem {
		if _, ok := LookupDefinition(prefix + field); !ok {
			t.Errorf("missing definition for %s", field)
		}
	}
	for path := range Definitions() {
		if field, ok := strings.CutPrefix(path, prefix); ok {
			if _, ok := mem[field]; !ok {
				t.Errorf("definition for unsampled field %s", field)
			}
		}
	}
}
