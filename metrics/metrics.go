// Package metrics declares and samples rqlite metrics. Packages register
// expvar metrics during initialization and update the returned handles
// directly. Node-local sources can register groups of metrics read together.
package metrics

import (
	"errors"
	"expvar"
	"fmt"
	"slices"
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
	sources  []*Source
)

// Do visits each registered expvar metric with its live value. Callers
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

// Source groups metrics read together from a subsystem.
type Source struct {
	Namespace string
	// Fields are relative to Namespace.
	Fields []Definition
	// Read returns values keyed by each field's exact Name, including any dots.
	// Leave the map and its values unchanged after returning.
	// Independent collectors may call Read concurrently.
	Read func() (map[string]any, error)
}

// RegisterSource makes a source available to all collectors. The returned
// function removes it from future collections. Reads in progress may finish.
func RegisterSource(src Source) (unregister func(), err error) {
	if src.Namespace == "" || src.Read == nil {
		return nil, errors.New("a metric source requires a namespace and a read function")
	}
	src.Fields = slices.Clone(src.Fields)
	for i := range src.Fields {
		src.Fields[i].Namespace = src.Namespace
	}

	mu.Lock()
	defer mu.Unlock()
	if expvar.Get(src.Namespace) != nil || hasSource(src.Namespace) {
		return nil, fmt.Errorf("duplicate metric namespace %q", src.Namespace)
	}
	sources = append(sources, &src)
	return func() {
		mu.Lock()
		defer mu.Unlock()
		if i := slices.Index(sources, &src); i >= 0 {
			sources = slices.Delete(sources, i, i+1)
		}
	}, nil
}

// hasSource requires mu to be held.
func hasSource(namespace string) bool {
	return slices.ContainsFunc(sources, func(s *Source) bool { return s.Namespace == namespace })
}

func registeredSources() []*Source {
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(sources)
}

// Collect visits registered expvar metrics and the declared fields present
// in each source's readings. It preserves the concrete types of the values.
// Each source is read once. A failed read skips only that source and is
// reported by namespace in the returned map, which is nil on success.
func Collect(f func(Definition, any)) map[string]string {
	Do(func(d Definition, v expvar.Var) {
		switch v := v.(type) {
		case *expvar.Int:
			f(d, v.Value())
		case *expvar.Float:
			f(d, v.Value())
		}
	})

	var errs map[string]string
	for _, src := range registeredSources() {
		values, err := src.Read()
		if err != nil {
			if errs == nil {
				errs = make(map[string]string)
			}
			errs[src.Namespace] = err.Error()
			continue
		}
		for _, d := range src.Fields {
			if value, ok := values[d.Name]; ok {
				f(d, value)
			}
		}
	}
	return errs
}

// Map groups metrics under one expvar namespace.
type Map struct {
	namespace string
	vars      *expvar.Map
}

// NewMap publishes an expvar map. Like expvar.NewMap, it panics on duplicates.
func NewMap(namespace string) *Map {
	mu.Lock()
	defer mu.Unlock()
	if hasSource(namespace) {
		panic("duplicate metric namespace: " + namespace)
	}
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
