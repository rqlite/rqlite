// Package otlp periodically pushes registered rqlite metrics and Go runtime
// metrics to an OpenTelemetry Collector using OTLP over gRPC.
package otlp

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/rqlite/rqlite/v10/internal/rsync"
	"github.com/rqlite/rqlite/v10/metrics"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// stopTimeout bounds the final export of metrics performed when the Service
// is stopped.
const stopTimeout = 5 * time.Second

var (
	stats           = metrics.NewMap("otlp")
	numExports      = stats.Counter("exports", metrics.Count, "Successful OTLP metric exports.")
	numExportErrors = stats.Counter("export_errors", metrics.Count, "OTLP metric exports that returned an error.")
)

// Service periodically pushes rqlite metrics, in OTLP format, to an
// OpenTelemetry Collector.
type Service struct {
	cfg     Config
	mp      *sdkmetric.MeterProvider
	running *rsync.AtomicBool

	// Keep separate counts for /status so a new Service starts at zero.
	// The registered counters accumulate exports across all Services for
	// the lifetime of the process.
	exports       atomic.Int64
	exportErrors  atomic.Int64
	lastSuccess   rsync.AtomicTime
	lastError     rsync.AtomicString
	lastErrorTime rsync.AtomicTime

	logger *log.Logger
}

// NewService returns a new Service with the given configuration. Reporting
// does not begin until Start is called.
func NewService(cfg Config) *Service {
	return &Service{
		cfg:     cfg,
		running: rsync.NewAtomicBool(),
		logger:  log.New(os.Stderr, "[otlp-metrics] ", log.LstdFlags),
	}
}

// Start starts periodic reporting of metrics to the Collector. The
// connection to the Collector is established lazily, so Start succeeds
// even if the Collector is not yet reachable.
func (s *Service) Start() error {
	if s.running.Is() {
		return nil
	}
	if err := s.cfg.Validate(); err != nil {
		return err
	}

	// Declare the same schema URL as the default resource, since merging two
	// resources with differing, non-empty schema URLs fails. Doing so means
	// the merge keeps working when an OTel SDK upgrade advances the default
	// resource's semantic-convention version ahead of the one imported here.
	// The service attributes set below are stable across those versions.
	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			resource.Default().SchemaURL(),
			semconv.ServiceName("rqlite"),
			semconv.ServiceVersion(s.cfg.Version),
			semconv.ServiceInstanceID(s.cfg.NodeID),
		),
	)
	if err != nil {
		return fmt.Errorf("failed to create resource: %s", err)
	}

	opts := []otlpmetricgrpc.Option{
		otlpmetricgrpc.WithEndpoint(s.cfg.Endpoint),
		// Let the next interval send updated gauges and cumulative counters.
		// Retrying an export can delay shutdown when the Collector is offline.
		otlpmetricgrpc.WithRetry(otlpmetricgrpc.RetryConfig{Enabled: false}),
	}
	if s.cfg.Insecure {
		// Ensure -otlp-insecure forces a plaintext connection even when
		// OpenTelemetry environment variables specify TLS certificates.
		opts = append(opts, otlpmetricgrpc.WithDialOption(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		))
	} else {
		tlsCfg, err := s.cfg.TLSConfig()
		if err != nil {
			return fmt.Errorf("failed to create TLS config: %s", err)
		}
		opts = append(opts, otlpmetricgrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg)))
	}
	exp, err := otlpmetricgrpc.New(context.Background(), opts...)
	if err != nil {
		return fmt.Errorf("failed to create OTLP exporter: %s", err)
	}

	reporter := &reportingExporter{Exporter: exp, service: s}
	s.mp = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(reporter,
			sdkmetric.WithInterval(s.cfg.Interval),
			sdkmetric.WithProducer(NewBridge()))),
	)

	// Export happens on a background goroutine, so route any errors it
	// encounters to this service's logger.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		s.logger.Printf("error exporting metrics: %s", err)
	}))

	if err := runtime.Start(runtime.WithMeterProvider(s.mp)); err != nil {
		s.shutdownProvider()
		return fmt.Errorf("failed to start Go runtime metrics collection: %s", err)
	}

	s.running.Set()
	s.logger.Printf("reporting metrics to %s every %s", s.cfg.Endpoint, s.cfg.Interval)
	return nil
}

// Stop stops the service, performing a final export of metrics to the
// Collector before returning.
func (s *Service) Stop() {
	if s.running.IsNot() {
		return
	}
	s.shutdownProvider()
	s.running.Unset()
}

// Stats returns the status of the Service. The last error remains visible
// after recovery, alongside the time of the most recent successful export.
func (s *Service) Stats() (map[string]any, error) {
	status := map[string]any{
		"endpoint":      s.cfg.Endpoint,
		"interval":      s.cfg.Interval.String(),
		"insecure":      s.cfg.Insecure,
		"no_verify":     s.cfg.InsecureSkipVerify,
		"running":       s.running.Is(),
		"exports":       s.exports.Load(),
		"export_errors": s.exportErrors.Load(),
	}
	if t := s.lastSuccess.Load(); !t.IsZero() {
		status["last_success"] = t
	}
	if t := s.lastErrorTime.Load(); !t.IsZero() {
		status["last_error"] = s.lastError.Load()
		status["last_error_time"] = t
	}
	return status, nil
}

func (s *Service) shutdownProvider() {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	if err := s.mp.Shutdown(ctx); err != nil {
		s.logger.Printf("error shutting down metrics provider: %s", err)
	}
}

// reportingExporter records the result of each periodic and shutdown export.
type reportingExporter struct {
	sdkmetric.Exporter
	service *Service
}

func (e *reportingExporter) Export(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	err := e.Exporter.Export(ctx, rm)
	s := e.service
	if err != nil {
		numExportErrors.Add(1)
		s.lastError.Store(err.Error())
		s.lastErrorTime.Store(time.Now().UTC())
		s.exportErrors.Add(1)
	} else {
		numExports.Add(1)
		s.lastSuccess.Store(time.Now().UTC())
		s.exports.Add(1)
	}
	return err
}
