package monitor

import (
	"maps"
	"sync"
)

// Metric types used by the history API. Info covers descriptive values
// such as the Raft role.
const (
	Counter = "counter"
	Gauge   = "gauge"
	Info    = "info"
)

// Definition describes a field's interpretation and the unit of its raw value.
type Definition struct {
	Type        string `json:"type"`
	Unit        string `json:"unit"`
	Description string `json:"description"`
}

var (
	definitionsMu sync.RWMutex
	definitions   = make(map[string]Definition)
)

// RegisterDefinitions publishes a source's field definitions for history and
// OTLP. Like expvar.Publish, it panics if a name is registered twice.
func RegisterDefinitions(source string, fields map[string]Definition) {
	definitionsMu.Lock()
	defer definitionsMu.Unlock()
	for field, def := range fields {
		path := source + "." + field
		if _, ok := definitions[path]; ok {
			panic("duplicate metric definition: " + path)
		}
		definitions[path] = def
	}
}

// LookupDefinition finds a field by its dotted path relative to a sample's values.
func LookupDefinition(path string) (Definition, bool) {
	definitionsMu.RLock()
	defer definitionsMu.RUnlock()
	d, ok := definitions[path]
	return d, ok
}

// Definitions returns a copy of all registered definitions keyed by field path.
func Definitions() map[string]Definition {
	definitionsMu.RLock()
	defer definitionsMu.RUnlock()
	return maps.Clone(definitions)
}
