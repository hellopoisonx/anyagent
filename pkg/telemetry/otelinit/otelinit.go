// Package otelinit bootstraps the global OpenTelemetry SDK providers and
// OTLP/HTTP exporters for binary entrypoints and integration tests.
package otelinit

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const defaultMetricInterval = 15 * time.Second

// Config controls OpenTelemetry SDK initialization. Zero values honor standard
// OTEL_* environment variables.
type Config struct {
	ServiceName    string
	ServiceVersion string
	TenantID       string
	MetricInterval time.Duration

	// Optional test/custom overrides; when nil and an OTLP endpoint env var is
	// set, Init builds standard OTLP/HTTP exporters from the environment.
	TraceExporter sdktrace.SpanExporter
	MetricReader  sdkmetric.Reader
	LogExporter   sdklog.Exporter
}

// Init configures the global OpenTelemetry W3C propagator, TracerProvider,
// MeterProvider, and LoggerProvider. When no OTLP endpoint or override is
// configured (or OTEL_SDK_DISABLED=true), Init installs no providers and
// returns a no-op shutdown function with enabled=false.
func Init(ctx context.Context, cfg Config) (shutdown func(context.Context) error, enabled bool, err error) {
	noop := func(context.Context) error { return nil }
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		return noop, false, nil
	}

	tracesOn := cfg.TraceExporter != nil ||
		(hasEndpoint("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") && !exporterDisabled("OTEL_TRACES_EXPORTER"))
	metricsOn := cfg.MetricReader != nil ||
		(hasEndpoint("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") && !exporterDisabled("OTEL_METRICS_EXPORTER"))
	logsOn := cfg.LogExporter != nil ||
		(hasEndpoint("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT") && !exporterDisabled("OTEL_LOGS_EXPORTER"))
	if !tracesOn && !metricsOn && !logsOn {
		return noop, false, nil
	}

	res, err := buildResource(ctx, cfg)
	if err != nil {
		return noop, false, err
	}

	var closers []func(context.Context) error

	if tracesOn {
		exp := cfg.TraceExporter
		var spanOpt sdktrace.TracerProviderOption
		if exp == nil {
			exp, err = otlptracehttp.New(ctx)
			if err != nil {
				return noop, false, err
			}
			spanOpt = sdktrace.WithBatcher(exp)
		} else {
			spanOpt = sdktrace.WithSyncer(exp)
		}
		tp := sdktrace.NewTracerProvider(
			sdktrace.WithResource(res),
			spanOpt,
		)
		otel.SetTracerProvider(tp)
		closers = append(closers, tp.Shutdown)
	}

	if metricsOn {
		reader := cfg.MetricReader
		if reader == nil {
			exp, err := otlpmetrichttp.New(ctx)
			if err != nil {
				_ = shutdownAll(ctx, closers)
				return noop, false, err
			}
			interval := cfg.MetricInterval
			if interval <= 0 {
				interval = defaultMetricInterval
			}
			reader = sdkmetric.NewPeriodicReader(exp, sdkmetric.WithInterval(interval))
		}
		mp := sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res),
			sdkmetric.WithReader(reader),
		)
		otel.SetMeterProvider(mp)
		closers = append(closers, mp.Shutdown)
	}

	if logsOn {
		exp := cfg.LogExporter
		var proc sdklog.Processor
		if exp == nil {
			exp, err = otlploghttp.New(ctx)
			if err != nil {
				_ = shutdownAll(ctx, closers)
				return noop, false, err
			}
			proc = sdklog.NewBatchProcessor(exp)
		} else {
			proc = sdklog.NewSimpleProcessor(exp)
		}
		lp := sdklog.NewLoggerProvider(
			sdklog.WithResource(res),
			sdklog.WithProcessor(proc),
		)
		global.SetLoggerProvider(lp)
		closers = append(closers, lp.Shutdown)
	}

	return func(shutdownCtx context.Context) error {
		return shutdownAll(shutdownCtx, closers)
	}, true, nil
}

func buildResource(ctx context.Context, cfg Config) (*resource.Resource, error) {
	var attrs []attribute.KeyValue
	if strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME")) == "" {
		name := strings.TrimSpace(cfg.ServiceName)
		if name == "" {
			name = "anyagent"
		}
		attrs = append(attrs, attribute.String("service.name", name))
	}
	if v := strings.TrimSpace(cfg.ServiceVersion); v != "" {
		attrs = append(attrs, attribute.String("service.version", v))
	}
	if v := strings.TrimSpace(cfg.TenantID); v != "" && !strings.Contains(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), "anyagent.tenant_id=") {
		attrs = append(attrs, attribute.String("anyagent.tenant_id", v))
	}
	if !strings.Contains(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), "service.instance.id=") {
		if host, err := os.Hostname(); err == nil && host != "" {
			attrs = append(attrs, attribute.String("service.instance.id", host))
		}
	}
	return resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithHost(),
		resource.WithProcessPID(),
		resource.WithAttributes(attrs...),
	)
}

func hasEndpoint(signalEnv string) bool {
	return strings.TrimSpace(os.Getenv(signalEnv)) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
}

func exporterDisabled(envKey string) bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(envKey)), "none")
}

func shutdownAll(ctx context.Context, closers []func(context.Context) error) error {
	var errs []error
	for i := len(closers) - 1; i >= 0; i-- {
		if err := closers[i](ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
