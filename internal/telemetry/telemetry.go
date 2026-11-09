// Package telemetry wires the Go services to the host-local OTLP collector.
//
// Console logging stays the primary sink; OTLP is best-effort and asynchronous.
// The resource carries service.name, host.name, container.id and container.name
// so SigNoz can separate the three containers that share one image.
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/bridges/otellogrus"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

const defaultEndpoint = "127.0.0.1:4317"

type config struct {
	enabled       bool
	endpoint      string
	serviceName   string
	hostName      string
	containerID   string
	containerName string
}

// Provider owns the OTLP log pipeline. A nil or disabled provider is valid and
// makes every method a no-op.
type Provider struct {
	lp   *sdklog.LoggerProvider
	hook logrus.Hook
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func enabledFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(env("OTEL_ENABLED", "1"))) {
	case "0", "false", "no", "off":
		return false
	}
	return true
}

// normalizeEndpoint accepts host, host:port, http://host:port and returns host:port.
func normalizeEndpoint(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return defaultEndpoint
	}
	if u, err := url.Parse(s); err == nil && u.Host != "" {
		s = u.Host
	}
	s = strings.TrimPrefix(strings.TrimPrefix(s, "http://"), "https://")
	if _, _, err := net.SplitHostPort(s); err == nil {
		return s
	}
	return net.JoinHostPort(strings.TrimSuffix(s, ":"), "4317")
}

func serviceName(mode string) string {
	if v := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME")); v != "" {
		return v
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = "server"
	}
	return "broker_massive_" + mode
}

var containerIDRe = regexp.MustCompile(`([0-9a-f]{64})`)

// containerID reads the Docker cgroup id, then falls back to a hex HOSTNAME.
func containerID() string {
	if v := strings.TrimSpace(os.Getenv("CONTAINER_ID")); v != "" {
		return v
	}
	if b, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		if m := containerIDRe.FindSubmatch(b); m != nil {
			return string(m[1])
		}
	}
	h := strings.TrimSpace(os.Getenv("HOSTNAME"))
	if len(h) == 12 || len(h) == 64 {
		if _, err := filepath.Match("[0-9a-f]*", h); err == nil {
			return h
		}
	}
	return ""
}

func hostName() string {
	if v := strings.TrimSpace(os.Getenv("OTEL_HOSTNAME")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("HOST_HOSTNAME")); v != "" {
		return v
	}
	if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
		return h
	}
	return "unknown"
}

func configFromEnv(mode string) config {
	return config{
		enabled:       enabledFromEnv(),
		endpoint:      normalizeEndpoint(env("OTEL_ENDPOINT", defaultEndpoint)),
		serviceName:   serviceName(mode),
		hostName:      hostName(),
		containerID:   containerID(),
		containerName: env("CONTAINER_NAME", env("OTEL_CONTAINER_NAME", "")),
	}
}

// Init creates the OTLP/gRPC log pipeline. It does not wait for the collector:
// export failures are handled by the batch processor in the background.
func Init(ctx context.Context, mode string) (*Provider, error) {
	cfg := configFromEnv(mode)
	if !cfg.enabled {
		return &Provider{}, nil
	}
	exp, err := otlploggrpc.New(ctx,
		otlploggrpc.WithEndpoint(cfg.endpoint),
		otlploggrpc.WithInsecure(),
		otlploggrpc.WithTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("otlp log exporter: %w", err)
	}
	attrs := []attribute.KeyValue{
		semconv.ServiceName(cfg.serviceName),
		semconv.HostName(cfg.hostName),
	}
	if cfg.containerID != "" {
		attrs = append(attrs, attribute.String("container.id", cfg.containerID))
	}
	if cfg.containerName != "" {
		attrs = append(attrs, attribute.String("container.name", cfg.containerName))
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(attrs...),
		resource.WithSchemaURL(semconv.SchemaURL),
	)
	if err != nil {
		return nil, fmt.Errorf("otel resource: %w", err)
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exp,
			sdklog.WithExportInterval(time.Second),
			sdklog.WithExportTimeout(10*time.Second),
			sdklog.WithMaxQueueSize(10_000),
			sdklog.WithExportMaxBatchSize(256),
		)),
	)
	return &Provider{
		lp:   lp,
		hook: otellogrus.NewHook("broker-massive", otellogrus.WithLoggerProvider(lp)),
	}, nil
}

// LogrusHook returns the OTLP bridge for logrus, or nil when telemetry is off.
func (p *Provider) LogrusHook() logrus.Hook {
	if p == nil {
		return nil
	}
	return p.hook
}

// SlogHandler tees records to the console handler and the OTLP handler.
func (p *Provider) SlogHandler(name string, console slog.Handler) slog.Handler {
	if p == nil || p.lp == nil {
		return console
	}
	otel := otelslog.NewHandler(name, otelslog.WithLoggerProvider(p.lp))
	if console == nil {
		return otel
	}
	return teeHandler{console: console, otel: otel}
}

// Shutdown flushes pending records. Call it after the service loop ends.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil || p.lp == nil {
		return nil
	}
	return p.lp.Shutdown(ctx)
}

type teeHandler struct {
	console slog.Handler
	otel    slog.Handler
}

func (t teeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return t.console.Enabled(ctx, level) || t.otel.Enabled(ctx, level)
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	if err := t.console.Handle(ctx, r.Clone()); err != nil {
		return err
	}
	return t.otel.Handle(ctx, r.Clone())
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return teeHandler{console: t.console.WithAttrs(attrs), otel: t.otel.WithAttrs(attrs)}
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	return teeHandler{console: t.console.WithGroup(name), otel: t.otel.WithGroup(name)}
}
