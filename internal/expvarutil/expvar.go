// Package expvarutil provides helpers for reading expvar metrics.
package expvarutil

import (
	"expvar"
	"math"
)

// Numbers snapshots the top-level integers and finite floats in m.
// Nested maps and other expvar types are skipped.
func Numbers(m *expvar.Map) map[string]any {
	values := make(map[string]any)
	m.Do(func(kv expvar.KeyValue) {
		switch v := kv.Value.(type) {
		case *expvar.Int:
			values[kv.Key] = v.Value()
		case *expvar.Float:
			// A non-finite float would prevent JSON encoding of the entire history.
			f := v.Value()
			if !math.IsNaN(f) && !math.IsInf(f, 0) {
				values[kv.Key] = f
			}
		}
	})
	return values
}
