package otlp

import (
	"context"
	"expvar"
	"time"

	"github.com/rqlite/rqlite/v10/internal/metrics"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// scopeName is the instrumentation scope for all metrics produced by the Bridge.
const scopeName = "github.com/rqlite/rqlite/v10/otlp"

// Bridge converts registered rqlite metrics to the OpenTelemetry metrics data model.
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

// Produce reads the current values of registered metrics on each call.
// Only explicit declarations in internal/metrics are exported.
// Produce never returns an error because doing so would suppress the export
// of all other metrics gathered in the same collection cycle.
func (b *Bridge) Produce(_ context.Context) ([]metricdata.ScopeMetrics, error) {
	now := time.Now()
	var out []metricdata.Metrics
	metrics.Do(func(d metrics.Definition, value expvar.Var) {
		switch v := value.(type) {
		case *expvar.Int:
			out = append(out, newMetric(d, v.Value(), b.startTime, now))
		case *expvar.Float:
			out = append(out, newMetric(d, v.Value(), b.startTime, now))
		}
	})
	if len(out) == 0 {
		return nil, nil
	}
	return []metricdata.ScopeMetrics{
		{
			Scope:   instrumentation.Scope{Name: scopeName},
			Metrics: out,
		},
	}, nil
}

// newMetric returns a single metric holding the given value, either as a
// gauge, or as a monotonic cumulative sum starting at startTime.
func newMetric[N int64 | float64](d metrics.Definition, value N, startTime, now time.Time) metricdata.Metrics {
	m := metricdata.Metrics{
		Name:        "rqlite." + d.Namespace + "." + d.Name,
		Unit:        d.Unit,
		Description: d.Description,
	}
	dp := metricdata.DataPoint[N]{
		Time:  now,
		Value: value,
	}
	if d.Type == metrics.Gauge {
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
