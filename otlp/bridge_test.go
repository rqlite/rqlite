package otlp

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/rqlite/rqlite/v10/internal/metrics"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func Test_BridgeProduce(t *testing.T) {
	b := NewBridge()
	m, name := newTestMap()
	// A _size suffix need not imply a gauge, and a gauge needs no suffix.
	total := m.Counter("total_size", metrics.Bytes, "Bytes processed.")
	total.Add(5)
	m.Gauge("pending", metrics.Count, "Pending requests.").Set(123)
	m.FloatGauge("compression", metrics.Ratio, "Compression ratio.").Set(0.75)

	sms, err := b.Produce(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if len(sms) != 1 {
		t.Fatalf("expected 1 ScopeMetrics, got %d", len(sms))
	}
	if sms[0].Scope.Name != scopeName {
		t.Fatalf("unexpected scope name %s", sms[0].Scope.Name)
	}
	prefix := "rqlite." + name + "."

	sum := findMetric(t, sms, prefix+"total_size")
	if sum.Unit != "By" || sum.Description != "Bytes processed." {
		t.Fatalf("unexpected counter metadata: %+v", sum)
	}
	sumData, ok := sum.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("total_size is %T, want Sum[int64]", sum.Data)
	}
	if !sumData.IsMonotonic {
		t.Fatalf("total_size should be monotonic")
	}
	if sumData.Temporality != metricdata.CumulativeTemporality {
		t.Fatalf("total_size temporality = %v, want cumulative", sumData.Temporality)
	}
	if len(sumData.DataPoints) != 1 {
		t.Fatalf("total_size has %d data points, want 1", len(sumData.DataPoints))
	}
	if v := sumData.DataPoints[0].Value; v != 5 {
		t.Fatalf("total_size = %d, want 5", v)
	}
	if sumData.DataPoints[0].StartTime.IsZero() {
		t.Fatalf("total_size has zero start time")
	}

	gauge := findMetric(t, sms, prefix+"pending")
	gaugeData, ok := gauge.Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("pending is %T, want Gauge[int64]", gauge.Data)
	}
	if v := gaugeData.DataPoints[0].Value; v != 123 {
		t.Fatalf("pending = %d, want 123", v)
	}
	if gauge.Unit != "" || gauge.Description != "Pending requests." {
		t.Fatalf("unexpected gauge metadata: %+v", gauge)
	}

	fgauge := findMetric(t, sms, prefix+"compression")
	fgaugeData, ok := fgauge.Data.(metricdata.Gauge[float64])
	if !ok {
		t.Fatalf("compression is %T, want Gauge[float64]", fgauge.Data)
	}
	if v := fgaugeData.DataPoints[0].Value; v != 0.75 {
		t.Fatalf("compression = %f, want 0.75", v)
	}
	if fgauge.Unit != "1" || fgauge.Description != "Compression ratio." {
		t.Fatalf("unexpected float gauge metadata: %+v", fgauge)
	}

	// Counter updates must be reflected, and the start time must be stable.
	total.Add(2)
	sms2, err := b.Produce(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	sum2Data := findMetric(t, sms2, prefix+"total_size").Data.(metricdata.Sum[int64])
	if v := sum2Data.DataPoints[0].Value; v != 7 {
		t.Fatalf("total_size = %d, want 7", v)
	}
	if !sum2Data.DataPoints[0].StartTime.Equal(sumData.DataPoints[0].StartTime) {
		t.Fatalf("start time changed between Produce calls")
	}
}

func Test_BridgeRegisteredSource(t *testing.T) {
	b := NewBridge()
	m, name := newTestMap()
	m.Counter("reads", metrics.Count, "Reads.").Add(1)

	const index uint64 = 1<<53 + 1
	reads := 0
	unregister, err := metrics.RegisterSource(metrics.Source{
		Namespace: "raft",
		Fields: []metrics.Definition{
			{Name: "role", Type: metrics.Info, Description: "Local Raft role."},
			{Name: "term", Type: metrics.Gauge},
			{Name: "commit_index", Type: metrics.Gauge},
			{Name: "applied_index", Type: metrics.Gauge},
		},
		Read: func() (map[string]any, error) {
			reads++
			if reads == 1 {
				return nil, errors.New("store not open")
			}
			return map[string]any{
				"role":          "Leader",
				"term":          uint64(3),
				"commit_index":  index,
				"applied_index": index - 1,
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unregister)

	// An unavailable source must not suppress other metrics.
	sms, err := b.Produce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	findMetric(t, sms, "rqlite."+name+".reads")
	if hasMetric(sms, "rqlite.raft.role") {
		t.Fatal("exported a role for an unavailable source")
	}

	sms, err = b.Produce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for field, want := range map[string]int64{
		"term":          3,
		"commit_index":  int64(index),
		"applied_index": int64(index - 1),
	} {
		m := findMetric(t, sms, "rqlite.raft."+field)
		g, ok := m.Data.(metricdata.Gauge[int64])
		if !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value != want {
			t.Fatalf("%s = %+v, want integer gauge %d", field, m.Data, want)
		}
	}
	role := findMetric(t, sms, "rqlite.raft.role")
	g, ok := role.Data.(metricdata.Gauge[int64])
	if !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value != 1 || role.Description != "Local Raft role." {
		t.Fatalf("unexpected role metric: %+v", role)
	}
	if v, ok := g.DataPoints[0].Attributes.Value("role"); !ok || v.AsString() != "Leader" {
		t.Fatalf("unexpected role attribute: %v", v)
	}
}

func Test_BridgeIntegerRange(t *testing.T) {
	unregister, err := metrics.RegisterSource(metrics.Source{
		Namespace: "test.range",
		Fields: []metrics.Definition{
			{Name: "count", Type: metrics.Counter},
			{Name: "max", Type: metrics.Gauge},
			{Name: "overflow", Type: metrics.Gauge},
		},
		Read: func() (map[string]any, error) {
			return map[string]any{
				"count":    2,
				"max":      uint64(math.MaxInt64),
				"overflow": uint64(math.MaxInt64) + 1,
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unregister)
	sms, err := NewBridge().Produce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	count := findMetric(t, sms, "rqlite.test.range.count")
	if sum, ok := count.Data.(metricdata.Sum[int64]); !ok || len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 2 {
		t.Fatalf("unexpected counter: %+v", count)
	}
	maximum := findMetric(t, sms, "rqlite.test.range.max")
	if g, ok := maximum.Data.(metricdata.Gauge[int64]); !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value != math.MaxInt64 {
		t.Fatalf("unexpected maximum: %+v", maximum)
	}
	if hasMetric(sms, "rqlite.test.range.overflow") {
		t.Fatal("exported a uint64 that does not fit in int64")
	}
}

func Test_BridgeSkipsUnregisteredExpvars(t *testing.T) {
	m, name := newTestMap()
	m.Counter("registered", metrics.Count, "Registered counter.").Add(1)
	expvar.Get(name).(*expvar.Map).Add("extra", 2)
	expvar.NewMap(name+"_external").AddFloat("other", 0.5)

	sms, err := NewBridge().Produce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	prefix := "rqlite." + name
	findMetric(t, sms, prefix+".registered")
	if hasMetric(sms, prefix+".extra") || hasMetric(sms, prefix+"_external.other") {
		t.Fatal("exported a numeric expvar without a metric definition")
	}
}

func Test_BridgeManualReader(t *testing.T) {
	m, name := newTestMap()
	m.Counter("num_reads", metrics.Count, "Reads.").Add(42)

	reader := sdkmetric.NewManualReader(sdkmetric.WithProducer(NewBridge()))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("failed to collect: %s", err)
	}

	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != scopeName {
			continue
		}
		for _, metric := range sm.Metrics {
			if metric.Name == "rqlite."+name+".num_reads" {
				return
			}
		}
	}
	t.Fatalf("bridged metric not found in collected ResourceMetrics")
}

var testMapN atomic.Int64

// Expvar registrations persist between repeated runs in the same process.
func newTestMap() (*metrics.Map, string) {
	name := fmt.Sprintf("otlp.test_%d", testMapN.Add(1))
	return metrics.NewMap(name), name
}

// findMetric returns the named metric, failing the test if it is not present.
func findMetric(t *testing.T, sms []metricdata.ScopeMetrics, name string) metricdata.Metrics {
	t.Helper()
	for _, sm := range sms {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m
			}
		}
	}
	t.Fatalf("metric %s not found", name)
	return metricdata.Metrics{}
}

func hasMetric(sms []metricdata.ScopeMetrics, name string) bool {
	for _, sm := range sms {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return true
			}
		}
	}
	return false
}
