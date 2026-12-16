package monitor

import (
	"fmt"
	"runtime"
	"runtime/metrics"
)

// Keep the MemStats field names used by history clients. Each selected
// runtime metric is a scalar that can be read without a full ReadMemStats.
var memoryMetrics = [...]struct {
	field string
	name  string
}{
	{"HeapAlloc", "/memory/classes/heap/objects:bytes"},
	{"HeapObjects", "/gc/heap/objects:objects"},
	{"HeapReleased", "/memory/classes/heap/released:bytes"},
	{"NextGC", "/gc/heap/goal:bytes"},
	{"NumGC", "/gc/cycles/total:gc-cycles"},
	{"StackInuse", "/memory/classes/heap/stacks:bytes"},
	{"Sys", "/memory/classes/total:bytes"},
	{"TotalAlloc", "/gc/heap/allocs:bytes"},
}

// RuntimeStats returns the scheduler, memory, and GC values for one sample.
func RuntimeStats() (map[string]any, error) {
	var samples [len(memoryMetrics)]metrics.Sample
	for i, m := range memoryMetrics {
		samples[i].Name = m.name
	}
	metrics.Read(samples[:])

	mem := make(map[string]uint64, len(samples))
	for i, sample := range samples {
		if sample.Value.Kind() != metrics.KindUint64 {
			return nil, fmt.Errorf("expected uint64 for runtime metric %s", sample.Name)
		}
		mem[memoryMetrics[i].field] = sample.Value.Uint64()
	}
	return map[string]any{
		"num_goroutine": runtime.NumGoroutine(),
		"num_cpu":       runtime.NumCPU(),
		"GOMAXPROCS":    runtime.GOMAXPROCS(0),
		"memstats":      mem,
	}, nil
}

func init() {
	RegisterDefinitions("runtime", RuntimeMetricDefinitions())
}

// RuntimeMetricDefinitions returns the definitions for the RuntimeStats fields.
func RuntimeMetricDefinitions() map[string]Definition {
	return map[string]Definition{
		"GOMAXPROCS":            {Type: Gauge, Description: "Maximum number of CPUs that may execute Go code simultaneously."},
		"memstats.HeapAlloc":    {Type: Gauge, Unit: "By", Description: "Bytes in allocated Go heap objects, including unreachable objects awaiting collection."},
		"memstats.HeapObjects":  {Type: Gauge, Description: "Number of allocated Go heap objects."},
		"memstats.HeapReleased": {Type: Gauge, Unit: "By", Description: "Physical memory returned to the OS from idle heap spans."},
		"memstats.NextGC":       {Type: Gauge, Unit: "By", Description: "Target heap size for the next garbage collection."},
		"memstats.NumGC":        {Type: Counter, Description: "Completed Go garbage collection cycles."},
		"memstats.StackInuse":   {Type: Gauge, Unit: "By", Description: "Memory in stack spans."},
		"memstats.Sys":          {Type: Gauge, Unit: "By", Description: "Memory obtained from the OS by the Go runtime, including reserved virtual memory."},
		"memstats.TotalAlloc":   {Type: Counter, Unit: "By", Description: "Heap bytes allocated since process start, including objects subsequently freed."},
		"num_cpu":               {Type: Gauge, Description: "Logical CPUs available to the Go process at startup."},
		"num_goroutine":         {Type: Gauge, Description: "Goroutines currently in the process."},
	}
}
