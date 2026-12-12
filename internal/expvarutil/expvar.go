// Package expvarutil provides helpers for reading expvar metrics.
package expvarutil

import "expvar"

// Ints snapshots the integer values in m, including both counters and gauges.
func Ints(m *expvar.Map) map[string]any {
	values := make(map[string]any)
	m.Do(func(kv expvar.KeyValue) {
		if v, ok := kv.Value.(*expvar.Int); ok {
			values[kv.Key] = v.Value()
		}
	})
	return values
}
