package main

import (
	"context"
	"expvar"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rqlite/rqlite/v10/monitor"
)

func TestStartMetricsService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 3 * time.Second
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		svc, done, err := startMetricsService(ctx, monitor.Config{Interval: interval})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		queries := expvar.Get("db").(*expvar.Map).Get("queries").(*expvar.Int)
		before := queries.Value()
		queries.Add(1)
		defer queries.Add(-1)

		time.Sleep(2 * interval)
		synctest.Wait()
		cancel()
		<-done
		samples := svc.Store().All()
		if len(samples) != 3 {
			t.Fatalf("got %d samples, want 3", len(samples))
		}
		for i, sample := range samples {
			wantTime := start.Add(time.Duration(i) * interval)
			if !sample.Timestamp.Equal(wantTime) || len(sample.Errors) > 0 {
				t.Fatalf("sample %d: timestamp %v, want %v; errors %v", i, sample.Timestamp, wantTime, sample.Errors)
			}
			for source, key := range map[string]string{"http": "queries", "store": "num_snapshots", "db": "queries"} {
				value := sample.Values[source][key]
				if _, ok := value.(int64); !ok {
					t.Errorf("sample %d: %s.%s has type %T, want int64", i, source, key, value)
				}
			}
			rt := sample.Values["runtime"]
			mem, ok := rt["memstats"].(runtime.MemStats)
			goroutines, _ := rt["num_goroutine"].(int)
			if !ok || mem.HeapAlloc == 0 || goroutines < 1 {
				t.Errorf("sample %d missing Go heap or goroutine statistics", i)
			}
			wantQueries := before
			if i > 0 {
				wantQueries++
			}
			if got := sample.Values["db"]["queries"]; got != wantQueries {
				t.Errorf("sample %d: db.queries = %v, want %d", i, got, wantQueries)
			}
		}
	})
}
