package monitor

import "testing"

func TestDefinitionCopies(t *testing.T) {
	const path = "runtime.memstats.HeapAlloc"
	fields := RuntimeMetricDefinitions()
	want := fields["memstats.HeapAlloc"]
	delete(fields, "memstats.HeapAlloc")
	delete(Definitions(), path)

	if got, ok := LookupDefinition(path); !ok || got != want {
		t.Fatalf("registered definition changed: %+v", got)
	}
	if got := RuntimeMetricDefinitions()["memstats.HeapAlloc"]; got != want {
		t.Fatalf("source definition changed: %+v", got)
	}
}

func TestDuplicateDefinition(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate definition was accepted")
		}
	}()
	RegisterDefinitions("runtime", map[string]Definition{"num_cpu": {Type: Counter}})
}
