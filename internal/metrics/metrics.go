// Package metrics declares and samples rqlite metrics. Packages register
// expvar metrics during initialization and update the returned handles
// directly. Samplers can also read values from node-local sources.
package metrics

import (
	"expvar"
	"sync"
	"time"
)

// Type describes how a metric changes over time.
type Type string

const (
	Counter Type = "counter"
	Gauge   Type = "gauge"
	Info    Type = "info" // Descriptive state, such as a Raft role.
)

// Units use UCUM codes. Plain counts have no unit.
const (
	Count = ""
	Bytes = "By"
	Ratio = "1"
)

// Definition describes a metric in a namespace.
type Definition struct {
	Namespace   string
	Name        string
	Type        Type
	Unit        string
	Description string
}

type metric struct {
	def   Definition
	value expvar.Var
}

var (
	mu       sync.Mutex
	registry []metric
)

// Do visits each registered metric with its live expvar value. Callers
// should treat the values as read-only.
func Do(f func(Definition, expvar.Var)) {
	// Entries are immutable once appended. Take a slice header under the
	// lock so callbacks can run without holding it.
	mu.Lock()
	entries := registry
	mu.Unlock()
	for _, entry := range entries {
		f(entry.def, entry.value)
	}
}

// Map groups metrics under one expvar namespace.
type Map struct {
	namespace string
	vars      *expvar.Map
}

// NewMap publishes an expvar map. Like expvar.NewMap, it panics on duplicates.
func NewMap(namespace string) *Map {
	return &Map{namespace: namespace, vars: expvar.NewMap(namespace)}
}

// Counter declares a cumulative integer counter.
func (m *Map) Counter(name, unit, description string) *expvar.Int {
	v := new(expvar.Int)
	m.register(name, Counter, unit, description, v)
	return v
}

// Gauge declares an integer gauge.
func (m *Map) Gauge(name, unit, description string) *expvar.Int {
	v := new(expvar.Int)
	m.register(name, Gauge, unit, description, v)
	return v
}

// FloatGauge declares a floating-point gauge.
func (m *Map) FloatGauge(name, unit, description string) *expvar.Float {
	v := new(expvar.Float)
	m.register(name, Gauge, unit, description, v)
	return v
}

func (m *Map) register(name string, typ Type, unit, description string, v expvar.Var) {
	mu.Lock()
	defer mu.Unlock()
	if m.vars.Get(name) != nil {
		panic("duplicate metric: " + m.namespace + "." + name)
	}
	m.vars.Set(name, v)
	registry = append(registry, metric{
		def:   Definition{Namespace: m.namespace, Name: name, Type: typ, Unit: unit, Description: description},
		value: v,
	})
}

// Reset zeros the map's values in place so existing handles remain valid.
func (m *Map) Reset() {
	m.vars.Do(func(kv expvar.KeyValue) {
		switch v := kv.Value.(type) {
		case *expvar.Int:
			v.Set(0)
		case *expvar.Float:
			v.Set(0)
		}
	})
}

// Duration records elapsed time in the unit declared by the metric.
type Duration struct {
	value *expvar.Int
	unit  time.Duration
}

// Duration declares a gauge in whole milliseconds or microseconds.
func (m *Map) Duration(name string, unit time.Duration, description string) Duration {
	var code string
	switch unit {
	case time.Millisecond:
		code = "ms"
	case time.Microsecond:
		code = "us"
	default:
		panic("unsupported metric duration unit: " + unit.String())
	}
	return Duration{value: m.Gauge(name, code, description), unit: unit}
}

// Set records the given duration.
func (d Duration) Set(elapsed time.Duration) {
	d.value.Set(int64(elapsed / d.unit))
}

// Since records the time elapsed since start.
func (d Duration) Since(start time.Time) {
	d.Set(time.Since(start))
}
