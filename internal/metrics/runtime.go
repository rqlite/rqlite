package metrics

import (
	"fmt"
	"runtime"
	runtimemetrics "runtime/metrics"
)

// Read only the scalar memory and GC metrics we retain, without a full
// runtime.ReadMemStats. Each Go metric is paired with its sample definition.
var memoryMetrics = [...]struct {
	path  string
	field Definition
}{
	{"/memory/classes/heap/objects:bytes", Definition{Name: "HeapAlloc", Type: Gauge, Unit: Bytes, Description: "Bytes in allocated Go heap objects."}},
	{"/gc/heap/objects:objects", Definition{Name: "HeapObjects", Type: Gauge, Description: "Number of allocated Go heap objects."}},
	{"/memory/classes/heap/released:bytes", Definition{Name: "HeapReleased", Type: Gauge, Unit: Bytes, Description: "Physical memory returned to the OS from idle heap spans."}},
	{"/gc/heap/goal:bytes", Definition{Name: "NextGC", Type: Gauge, Unit: Bytes, Description: "Target heap size for the next garbage collection."}},
	{"/gc/cycles/total:gc-cycles", Definition{Name: "NumGC", Type: Counter, Description: "Completed garbage collection cycles."}},
	{"/memory/classes/heap/stacks:bytes", Definition{Name: "StackInuse", Type: Gauge, Unit: Bytes, Description: "Memory in stack spans."}},
	{"/memory/classes/total:bytes", Definition{Name: "Sys", Type: Gauge, Unit: Bytes, Description: "Memory obtained from the OS by the Go runtime, including reserved virtual memory."}},
	{"/gc/heap/allocs:bytes", Definition{Name: "TotalAlloc", Type: Counter, Unit: Bytes, Description: "Heap bytes allocated since process start, including objects subsequently freed."}},
}

func runtimeSource() Source {
	const (
		goroutines = "num_goroutine"
		cpus       = "num_cpu"
		maxProcs   = "GOMAXPROCS"
		memStats   = "memstats"
	)
	fields := []Definition{
		{Name: goroutines, Type: Gauge, Description: "Goroutines currently in the process."},
		{Name: cpus, Type: Gauge, Description: "Logical CPUs available at process startup."},
		{Name: maxProcs, Type: Gauge, Description: "Maximum number of CPUs that may execute Go code simultaneously."},
	}
	for _, m := range memoryMetrics {
		d := m.field
		d.Name = memStats + "." + d.Name
		fields = append(fields, d)
	}
	return Source{
		Namespace: "runtime",
		Fields:    fields,
		Read: func() (map[string]any, error) {
			mem, err := readMemory()
			if err != nil {
				return nil, err
			}
			return map[string]any{
				goroutines: runtime.NumGoroutine(),
				cpus:       runtime.NumCPU(),
				maxProcs:   runtime.GOMAXPROCS(0),
				memStats:   mem,
			}, nil
		},
	}
}

func readMemory() (map[string]uint64, error) {
	var samples [len(memoryMetrics)]runtimemetrics.Sample
	for i, m := range memoryMetrics {
		samples[i].Name = m.path
	}
	runtimemetrics.Read(samples[:])
	mem := make(map[string]uint64, len(samples))
	for i, sample := range samples {
		if sample.Value.Kind() != runtimemetrics.KindUint64 {
			return nil, fmt.Errorf("expected uint64 for runtime metric %s", sample.Name)
		}
		mem[memoryMetrics[i].field.Name] = sample.Value.Uint64()
	}
	return mem, nil
}
