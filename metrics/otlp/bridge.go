package otlp

import (
	"context"
	"math"
	"time"

	"github.com/rqlite/rqlite/v10/metrics"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// scopeName is the instrumentation scope for all metrics produced by the Bridge.
const scopeName = "github.com/rqlite/rqlite/v10/metrics/otlp"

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
// Only metrics explicitly registered with the metrics package are exported.
// Produce never returns an error because doing so would suppress the export
// of all other metrics gathered in the same collection cycle.
func (b *Bridge) Produce(_ context.Context) ([]metricdata.ScopeMetrics, error) {
	now := time.Now()
	var out []metricdata.Metrics
	// A failed source is omitted for this pass. Keep exporting the others.
	metrics.Collect(func(d metrics.Definition, value any) {
		// The service already exports Go runtime metrics via OTel instrumentation.
		if d.Namespace == "runtime" {
			return
		}
		if d.Type == metrics.Info {
			// Represent descriptive state as a gauge, e.g. raft.role{role="Leader"} = 1.
			if state, ok := value.(string); ok {
				out = append(out, newMetric(d, int64(1), b.startTime, now, attribute.String(d.Name, state)))
			}
			return
		}
		switch v := value.(type) {
		case int:
			out = append(out, newMetric(d, int64(v), b.startTime, now))
		case int64:
			out = append(out, newMetric(d, v, b.startTime, now))
		case uint64:
			// OTLP integers are signed. Never wrap a large index or lose precision.
			if v <= math.MaxInt64 {
				out = append(out, newMetric(d, int64(v), b.startTime, now))
			}
		case float64:
			out = append(out, newMetric(d, v, b.startTime, now))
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
func newMetric[N int64 | float64](d metrics.Definition, value N, startTime, now time.Time, attrs ...attribute.KeyValue) metricdata.Metrics {
	m := metricdata.Metrics{
		Name:        "rqlite." + d.Namespace + "." + d.Name,
		Unit:        d.Unit,
		Description: d.Description,
	}
	dp := metricdata.DataPoint[N]{
		Attributes: attribute.NewSet(attrs...),
		Time:       now,
		Value:      value,
	}
	if d.Type != metrics.Counter {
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
