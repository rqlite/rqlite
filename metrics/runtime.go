package metrics

import (
	"fmt"
	"runtime"
	runtimemetrics "runtime/metrics"
)

func init() {
	if _, err := RegisterSource(runtimeSource()); err != nil {
		panic(err)
	}
}

// Use runtime/metrics to avoid reading all of runtime.MemStats on every pass.
// Pair each path with its definition so reads and field names stay in sync.
var memoryMetrics = [...]struct {
	path  string
	field Definition
}{
	{"/memory/classes/heap/objects:bytes", Definition{Name: "memstats.HeapAlloc", Type: Gauge, Unit: Bytes, Description: "Bytes in allocated Go heap objects."}},
	{"/gc/heap/objects:objects", Definition{Name: "memstats.HeapObjects", Type: Gauge, Description: "Number of allocated Go heap objects."}},
	{"/memory/classes/heap/released:bytes", Definition{Name: "memstats.HeapReleased", Type: Gauge, Unit: Bytes, Description: "Physical memory returned to the OS from idle heap spans."}},
	{"/gc/heap/goal:bytes", Definition{Name: "memstats.NextGC", Type: Gauge, Unit: Bytes, Description: "Target heap size for the next garbage collection."}},
	{"/gc/cycles/total:gc-cycles", Definition{Name: "memstats.NumGC", Type: Counter, Description: "Completed garbage collection cycles."}},
	{"/memory/classes/heap/stacks:bytes", Definition{Name: "memstats.StackInuse", Type: Gauge, Unit: Bytes, Description: "Memory in stack spans."}},
	{"/memory/classes/total:bytes", Definition{Name: "memstats.Sys", Type: Gauge, Unit: Bytes, Description: "Memory obtained from the OS by the Go runtime, including reserved virtual memory."}},
	{"/gc/heap/allocs:bytes", Definition{Name: "memstats.TotalAlloc", Type: Counter, Unit: Bytes, Description: "Heap bytes allocated since process start, including objects subsequently freed."}},
}

func runtimeSource() Source {
	const (
		goroutines = "num_goroutine"
		cpus       = "num_cpu"
		maxProcs   = "GOMAXPROCS"
	)
	fields := []Definition{
		{Name: goroutines, Type: Gauge, Description: "Goroutines currently in the process."},
		{Name: cpus, Type: Gauge, Description: "Logical CPUs available at process startup."},
		{Name: maxProcs, Type: Gauge, Description: "Maximum number of CPUs that may execute Go code simultaneously."},
	}
	for _, m := range memoryMetrics {
		fields = append(fields, m.field)
	}
	return Source{
		Namespace: "runtime",
		Fields:    fields,
		Read: func() (map[string]any, error) {
			values := make(map[string]any, len(fields))
			if err := readMemory(values); err != nil {
				return nil, err
			}
			values[goroutines] = runtime.NumGoroutine()
			values[cpus] = runtime.NumCPU()
			values[maxProcs] = runtime.GOMAXPROCS(0)
			return values, nil
		},
	}
}

func readMemory(values map[string]any) error {
	var samples [len(memoryMetrics)]runtimemetrics.Sample
	for i, m := range memoryMetrics {
		samples[i].Name = m.path
	}
	runtimemetrics.Read(samples[:])
	for i, sample := range samples {
		if sample.Value.Kind() != runtimemetrics.KindUint64 {
			return fmt.Errorf("expected uint64 for runtime metric %s", sample.Name)
		}
		values[memoryMetrics[i].field.Name] = sample.Value.Uint64()
	}
	return nil
}
