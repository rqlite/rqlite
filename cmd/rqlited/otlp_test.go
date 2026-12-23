package main

import (
	"context"
	"crypto/x509/pkix"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rtls"
	"github.com/rqlite/rqlite/v10/otlp"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestOTLPDisabledByDefault(t *testing.T) {
	_, cfg, err := Forge([]string{t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.OTLPMetricsInterval != otlp.DefaultInterval {
		t.Fatalf("default export interval = %s, want %s", cfg.OTLPMetricsInterval, otlp.DefaultInterval)
	}
	srv, err := startOTLPMetrics(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if srv != nil {
		srv.Stop()
		t.Fatal("started OTLP reporting without an endpoint")
	}
}

func TestOTLPInvalidFlags(t *testing.T) {
	const endpoint = "-otlp-endpoint=localhost:4317"
	for _, tt := range []struct {
		args   []string
		errExp string
	}{
		{[]string{"-otlp-insecure"}, "require -otlp-endpoint"},
		{[]string{"-otlp-endpoint=https://localhost:4317"}, "protocol scheme"},
		{[]string{"-otlp-endpoint=localhost"}, "not a valid address"},
		{[]string{endpoint, "-otlp-metrics-interval=0s"}, "-otlp-metrics-interval must be greater than zero"},
		{[]string{endpoint, "-otlp-metrics-interval=-1s"}, "-otlp-metrics-interval must be greater than zero"},
		{[]string{endpoint, "-otlp-cert=cert.pem"}, "both -otlp-cert and -otlp-key"},
		{[]string{endpoint, "-otlp-key=key.pem"}, "both -otlp-cert and -otlp-key"},
		{[]string{endpoint, "-otlp-insecure", "-otlp-no-verify"}, "-otlp-insecure cannot be used"},
		{[]string{endpoint, "-otlp-insecure", "-otlp-ca-cert=ca.pem"}, "-otlp-insecure cannot be used"},
	} {
		_, cfg, err := Forge(append(tt.args, t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), tt.errExp) {
			t.Errorf("%v: got %v, want error containing %q", tt.args, err, tt.errExp)
		}
	}
}

func TestOTLPCollector(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, err := rtls.GenerateSelfSignedCertIPSAN(pkix.Name{CommonName: "collector"}, time.Hour, 2048, net.ParseIP("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	clientCert, clientKey, err := rtls.GenerateCert(pkix.Name{CommonName: "node"}, time.Hour, 2048, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cert := write("server.crt", serverCert)
	key := write("server.key", serverKey)
	client := write("client.crt", clientCert)
	clientKeyFile := write("client.key", clientKey)
	tlsCfg, err := rtls.CreateServerConfig(cert, key, rtls.NoCACert, rtls.MTLSStateDisabled, rtls.NoVerifyCN)
	if err != nil {
		t.Fatal(err)
	}
	mtlsCfg, err := rtls.CreateServerConfig(cert, key, client, rtls.MTLSStateEnabled, "node")
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name    string
		creds   credentials.TransportCredentials
		args    []string
		failExp bool
	}{
		{"plaintext", nil, []string{"-otlp-insecure"}, false},
		{"untrusted by default", credentials.NewTLS(tlsCfg), nil, true},
		{"TLS", credentials.NewTLS(tlsCfg), []string{"-otlp-ca-cert", cert}, false},
		{"skip verification", credentials.NewTLS(tlsCfg), []string{"-otlp-no-verify"}, false},
		{"missing client certificate", credentials.NewTLS(mtlsCfg), []string{"-otlp-ca-cert", cert}, true},
		{"mutual TLS", credentials.NewTLS(mtlsCfg), []string{"-otlp-ca-cert", cert, "-otlp-cert", client, "-otlp-key", clientKeyFile}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var opts []grpc.ServerOption
			if tt.creds != nil {
				opts = append(opts, grpc.Creds(tt.creds))
			}
			server := grpc.NewServer(opts...)
			collectormetricspb.RegisterMetricsServiceServer(server, &testCollector{})
			go server.Serve(ln)
			t.Cleanup(server.Stop)

			// Use the shutdown flush to make exactly one export attempt.
			args := []string{"-otlp-endpoint", ln.Addr().String(), "-otlp-metrics-interval", "1h"}
			args = append(args, tt.args...)
			_, cfg, err := Forge(append(args, dir))
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			srv, err := startOTLPMetrics(cfg)
			if err != nil || srv == nil {
				t.Fatalf("expected OTLP reporting to start, got %v", err)
			}
			srv.Stop()
			stats, err := srv.Stats()
			exports, failures := int64(1), int64(0)
			if tt.failExp {
				exports, failures = 0, 1
			}
			if err != nil || stats["interval"] != time.Hour.String() ||
				stats["exports"] != exports || stats["export_errors"] != failures {
				t.Fatalf("unexpected export status: %v, err: %v", stats, err)
			}
		})
	}
}

type testCollector struct {
	collectormetricspb.UnimplementedMetricsServiceServer
}

func (*testCollector) Export(context.Context, *collectormetricspb.ExportMetricsServiceRequest) (*collectormetricspb.ExportMetricsServiceResponse, error) {
	return &collectormetricspb.ExportMetricsServiceResponse{}, nil
}
