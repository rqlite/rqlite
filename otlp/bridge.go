package otlp

import (
	"context"
	"expvar"
	"strings"
	"time"

	"github.com/rqlite/rqlite/v10/internal/metricdefs"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// scopeName is the instrumentation scope for all metrics produced by the Bridge.
const scopeName = "github.com/rqlite/rqlite/v10/otlp"

// gaugeOverrides lists gauge-style metrics whose names do not match any of
// the gauge naming heuristics in definition. Keyed by expvar map name, then key.
var gaugeOverrides = map[string]map[string]bool{
	"db.wal": {
		"compact_frames_input":  true,
		"compact_frames_output": true,
	},
	"snapshot": {
		"reap_snapshots": true,
		"reap_wals":      true,
	},
}

// unitOverrides lists metrics whose units cannot be determined from their
// names. Keyed by expvar map name, then key. Units are UCUM codes.
var unitOverrides = map[string]map[string]string{
	"snapshot": {
		"persist_size": "By",
	},
}

// Bridge converts expvar metrics to the OpenTelemetry metrics data model.
// It implements the go.opentelemetry.io/otel/sdk/metric Producer interface,
// and is safe for concurrent use.
type Bridge struct {
	startTime time.Time
}

// NewBridge returns a new Bridge. The creation time of the Bridge is used
// as the start time of all cumulative metrics it produces.
func NewBridge() *Bridge {
	return &Bridge{
		startTime: time.Now(),
	}
}

// Produce returns the current state of all expvar metrics in OpenTelemetry
// form. Each Int or Float key in each top-level expvar map is emitted as a
// metric named rqlite.<map>.<key>; keys holding other types are skipped. The
// expvar registry is walked on every call, so maps and keys registered after
// the Bridge is created are picked up automatically. It never returns an
// error, since doing so would suppress the export of all other metrics
// gathered in the same collection cycle.
func (b *Bridge) Produce(_ context.Context) ([]metricdata.ScopeMetrics, error) {
	now := time.Now()
	var metrics []metricdata.Metrics
	expvar.Do(func(kv expvar.KeyValue) {
		if kv.Key == "cmdline" || kv.Key == "memstats" {
			return
		}
		m, ok := kv.Value.(*expvar.Map)
		if !ok {
			return
		}
		m.Do(func(mkv expvar.KeyValue) {
			name := "rqlite." + kv.Key + "." + mkv.Key
			def := definition(kv.Key, mkv.Key)
			switch v := mkv.Value.(type) {
			case *expvar.Int:
				metrics = append(metrics, newMetric(name, def, v.Value(), b.startTime, now))
			case *expvar.Float:
				metrics = append(metrics, newMetric(name, def, v.Value(), b.startTime, now))
			}
		})
	})
	if len(metrics) == 0 {
		return nil, nil
	}
	return []metricdata.ScopeMetrics{
		{
			Scope:   instrumentation.Scope{Name: scopeName},
			Metrics: metrics,
		},
	}, nil
}

// newMetric returns a single metric holding the given value, either as a
// gauge, or as a monotonic cumulative sum starting at startTime.
func newMetric[N int64 | float64](name string, def metricdefs.Definition, value N, startTime, now time.Time) metricdata.Metrics {
	m := metricdata.Metrics{
		Name:        name,
		Unit:        def.Unit,
		Description: def.Description,
	}
	dp := metricdata.DataPoint[N]{
		Time:  now,
		Value: value,
	}
	if def.Type == metricdefs.Gauge {
		m.Data = metricdata.Gauge[N]{
			DataPoints: []metricdata.DataPoint[N]{dp},
		}
	} else {
		dp.StartTime = startTime
		m.Data = metricdata.Sum[N]{
			Temporality: metricdata.CumulativeTemporality,
			IsMonotonic: true,
			DataPoints:  []metricdata.DataPoint[N]{dp},
		}
	}
	return m
}

// definition uses the history catalog for shared fields and retains the existing
// expvar conventions for other maps, including dynamically registered ones.
func definition(mapName, key string) metricdefs.Definition {
	if d, ok := metricdefs.Lookup(mapName + "." + key); ok {
		return d
	}
	d := metricdefs.Definition{Type: metricdefs.Counter, Unit: metricUnit(mapName, key)}
	if gaugeOverrides[mapName][key] || strings.Contains(key, "duration") ||
		strings.HasSuffix(key, "_size") || strings.HasSuffix(key, "_ratio") || strings.HasPrefix(key, "last_") {
		d.Type = metricdefs.Gauge
	}
	return d
}

// metricUnit returns the UCUM unit code for the given expvar metric, or an
// empty string if the unit is unknown.
func metricUnit(mapName, key string) string {
	if u, ok := unitOverrides[mapName][key]; ok {
		return u
	}
	switch {
	case strings.Contains(key, "duration"):
		if strings.HasSuffix(key, "_us") {
			return "us"
		}
		return "ms"
	case strings.HasSuffix(key, "_ratio"):
		return "1"
	case strings.HasSuffix(key, "_bytes"):
		return "By"
	}
	return ""
}
