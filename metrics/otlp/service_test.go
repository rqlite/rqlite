package otlp

import (
	"context"
	"crypto/x509/pkix"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rtls"
	"github.com/rqlite/rqlite/v10/metrics"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Test_ServiceReportsMetrics(t *testing.T) {
	m, name := newTestMap()
	m.Counter("payload", metrics.Bytes, "Bytes sent.").Add(10)
	wantMetric := "rqlite." + name + ".payload"

	fc, addr := startFakeCollector(t)
	srv := NewService(Config{
		Endpoint: addr,
		Interval: 100 * time.Millisecond,
		Insecure: true,
		NodeID:   "node1",
		Version:  "v10.0.0",
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start service: %s", err)
	}
	defer srv.Stop()

	if stats, err := srv.Stats(); err != nil || stats["running"] != true {
		t.Fatalf("expected service to report running, got %v (err=%v)", stats, err)
	}

	var gotMetric, gotRuntime, gotServiceName, gotInstanceID bool
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, req := range fc.requests() {
			for _, rm := range req.GetResourceMetrics() {
				for _, attr := range rm.GetResource().GetAttributes() {
					if attr.GetKey() == "service.name" && attr.GetValue().GetStringValue() == "rqlite" {
						gotServiceName = true
					}
					if attr.GetKey() == "service.instance.id" && attr.GetValue().GetStringValue() == "node1" {
						gotInstanceID = true
					}
				}
				for _, sm := range rm.GetScopeMetrics() {
					for _, metric := range sm.GetMetrics() {
						if metric.GetName() == wantMetric {
							if metric.GetUnit() != "By" || metric.GetDescription() != "Bytes sent." {
								t.Fatalf("unexpected metric metadata: %v", metric)
							}
							gotMetric = true
						}
						if strings.HasPrefix(metric.GetName(), "go.") {
							gotRuntime = true
						}
						if strings.HasPrefix(metric.GetName(), "rqlite.runtime.") {
							t.Fatalf("duplicate runtime instrumentation: %s", metric.GetName())
						}
					}
				}
			}
		}
		if gotMetric && gotRuntime && gotServiceName && gotInstanceID {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !gotMetric || !gotRuntime || !gotServiceName || !gotInstanceID {
		t.Fatalf("timed out waiting for exports (metric=%v, runtime=%v, serviceName=%v, instanceID=%v)",
			gotMetric, gotRuntime, gotServiceName, gotInstanceID)
	}

	srv.Stop()
	if stats, err := srv.Stats(); err != nil || stats["running"] != false {
		t.Fatalf("expected service to report not running, got %v (err=%v)", stats, err)
	}
	srv.Stop() // Stopping a stopped service must be a no-op.
}

// Test_ServiceInsecureOverridesEnv verifies that -otlp-insecure takes
// precedence over OpenTelemetry TLS environment variables.
func Test_ServiceInsecureOverridesEnv(t *testing.T) {
	cert, _, err := rtls.GenerateCACert(pkix.Name{CommonName: "rqlite.test"}, time.Hour, 2048)
	if err != nil {
		t.Fatal(err)
	}
	certFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(certFile, cert, 0600); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, certFile)
			fc, addr := startFakeCollector(t)
			srv := NewService(Config{Endpoint: addr, Interval: time.Hour, Insecure: true})
			if err := srv.Start(); err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()

			// Start connects lazily, so force an export to verify the transport.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := srv.mp.ForceFlush(ctx); err != nil {
				t.Fatalf("plaintext export failed with %s set: %v", name, err)
			}
			if got := len(fc.requests()); got != 1 {
				t.Fatalf("plaintext Collector received %d exports, expected 1", got)
			}
		})
	}
}

func Test_ServiceExportRecovery(t *testing.T) {
	fc, addr := startFakeCollector(t)
	// Drive exports explicitly so each status check observes one completed call.
	srv := NewService(Config{Endpoint: addr, Interval: time.Hour, Insecure: true})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	initial, _ := srv.Stats()
	if initial["exports"] != int64(0) || initial["export_errors"] != int64(0) ||
		initial["last_success"] != nil || initial["last_error"] != nil || initial["last_error_time"] != nil {
		t.Fatalf("unexpected initial status: %v", initial)
	}
	okBefore, errorsBefore := numExports.Value(), numExportErrors.Value()
	fc.setError(status.Error(codes.Unavailable, "collector offline"))
	if err := srv.mp.ForceFlush(ctx); err == nil {
		t.Fatal("expected export failure")
	}
	failed, _ := srv.Stats()
	lastError, _ := failed["last_error"].(string)
	errorTime, _ := failed["last_error_time"].(time.Time)
	if failed["running"] != true || failed["exports"] != int64(0) || failed["export_errors"] != int64(1) ||
		failed["last_success"] != nil || !strings.Contains(lastError, "collector offline") || errorTime.IsZero() {
		t.Fatalf("unexpected failure status: %v", failed)
	}

	fc.setError(nil)
	if err := srv.mp.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	recovered, _ := srv.Stats()
	success, _ := recovered["last_success"].(time.Time)
	if recovered["exports"] != int64(1) || recovered["export_errors"] != int64(1) ||
		success.Before(errorTime) || recovered["last_error"] != lastError || recovered["last_error_time"] != errorTime {
		t.Fatalf("unexpected recovery status: %v", recovered)
	}
	if len(fc.requests()) != 2 || numExports.Value() != okBefore+1 || numExportErrors.Value() != errorsBefore+1 {
		t.Fatal("expected exactly one failed export and one successful export")
	}
	// A new service starts with empty status without resetting process totals.
	fresh, _ := NewService(srv.cfg).Stats()
	if fresh["exports"] != int64(0) || fresh["export_errors"] != int64(0) ||
		numExports.Value() != okBefore+1 || numExportErrors.Value() != errorsBefore+1 {
		t.Fatalf("unexpected counters after creating another service: %v", fresh)
	}
}

func Test_ServiceShutdownFlush(t *testing.T) {
	m, _ := newTestMap()
	m.Counter("num_writes", metrics.Count, "Writes.").Add(1)

	fc, addr := startFakeCollector(t)
	srv := NewService(Config{
		Endpoint: addr,
		Interval: time.Hour, // Ensure no periodic export happens.
		Insecure: true,
		NodeID:   "node2",
		Version:  "v10.0.0",
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start service: %s", err)
	}
	srv.Stop()

	stats, _ := srv.Stats()
	if len(fc.requests()) != 1 || stats["exports"] != int64(1) || stats["last_success"] == nil {
		t.Fatalf("expected one successful export on shutdown, got %v", stats)
	}
}

func Test_ServiceStartInvalidConfig(t *testing.T) {
	srv := NewService(Config{})
	if err := srv.Start(); err == nil {
		t.Fatalf("expected error starting service with invalid config")
	}
}

// fakeCollector is an in-process OTLP gRPC metrics collector.
type fakeCollector struct {
	collectormetricspb.UnimplementedMetricsServiceServer

	mu   sync.Mutex
	reqs []*collectormetricspb.ExportMetricsServiceRequest
	err  error
}

func (f *fakeCollector) Export(ctx context.Context, req *collectormetricspb.ExportMetricsServiceRequest) (*collectormetricspb.ExportMetricsServiceResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	if f.err != nil {
		return nil, f.err
	}
	return &collectormetricspb.ExportMetricsServiceResponse{}, nil
}

func (f *fakeCollector) setError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeCollector) requests() []*collectormetricspb.ExportMetricsServiceRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*collectormetricspb.ExportMetricsServiceRequest(nil), f.reqs...)
}

// startFakeCollector starts an OTLP gRPC metrics collector on a random
// local port, returning it along with its address.
func startFakeCollector(t *testing.T) (*fakeCollector, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %s", err)
	}
	fc := &fakeCollector{}
	srv := grpc.NewServer()
	collectormetricspb.RegisterMetricsServiceServer(srv, fc)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	return fc, ln.Addr().String()
}
