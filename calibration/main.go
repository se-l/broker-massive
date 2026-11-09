package calibration

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"example/internal/telemetry"
)

func env(k, d string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	if n, err := strconv.Atoi(env(k, "")); err == nil {
		return n
	}
	return d
}

// amqpURL builds the broker URL from AMQP_URL or the MQ* variables the other
// services already use.
func amqpURL() string {
	if v := os.Getenv("AMQP_URL"); v != "" {
		return v
	}
	host := env("MQHOST", "localhost:5672")
	vhost := env("MQVHOST", "/")
	if vhost == "/" || vhost == "" {
		vhost = ""
	} else {
		vhost = "/" + strings.TrimPrefix(vhost, "/")
	}
	return fmt.Sprintf("amqp://%s:%s@%s%s",
		env("MQUSER", "guest"), env("MQPASS", "guest"), host, vhost)
}

// Main runs the calibration service. RECORDING_EXCHANGE is the recorder's
// snapshot exchange; SURFACE_EXCHANGE is where surfaces go back out.
func Main(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tele, err := telemetry.Init(ctx, "calibration")
	if err != nil {
		fmt.Fprintf(os.Stderr, "OTLP logging disabled: %v\n", err)
	}
	log := slog.New(tele.SlogHandler("calibration", slog.NewJSONHandler(os.Stdout, nil)))
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tele.Shutdown(sctx)
	}()

	cfg := consumerConfig{
		AMQPURL:    amqpURL(),
		Exchange:   env("RECORDING_EXCHANGE", "massive.snapshots"),
		Queue:      env("CALIBRATION_QUEUE", "surface.calibration.snapshots"),
		Binding:    env("CALIBRATION_BINDING", "options.chain.*"),
		DLX:        env("CALIBRATION_DLX", "massive.snapshots.dlx"),
		DLQ:        env("CALIBRATION_DLQ", "massive.snapshots.dlq"),
		HealthAddr: env("CALIBRATION_HEALTH_ADDR", ":8082"),
	}
	out := env("SURFACE_EXCHANGE", "massive.surfaces")
	base := Config{
		Name:           env("CALIBRATION_CONFIG_NAME", "raw_svi_provisional"),
		FitVersion:     env("CALIBRATION_FIT_VERSION", "go-svi-0.1"),
		WindowMinutes:  envInt("CALIBRATION_WINDOW_MINUTES", 10),
		MinMoneyness:   -0.5,
		MaxMoneyness:   0.5,
		MinQuotesTenor: envInt("CALIBRATION_MIN_QUOTES_TENOR", 3),
	}
	for _, u := range strings.Split(env("CALIBRATION_UNDERLYINGS", "PLTR"), ",") {
		c := base
		c.Underlying = strings.ToUpper(strings.TrimSpace(u))
		if c.Underlying != "" {
			cfg.Configs = append(cfg.Configs, c)
		}
	}

	svc := NewService(cfg, log)
	// Publish target swap: surfaces leave on SURFACE_EXCHANGE, snapshots are read
	// from RECORDING_EXCHANGE; Service reuses one channel for both, so the second
	// declare is explicit here.
	svc.cfg.Exchange = cfg.Exchange
	go svc.Health(cfg.HealthAddr)
	log.Info("calibration service",
		"configs", len(cfg.Configs), "surface_exchange", out,
		"surface_id", base.SurfaceID())

	return svc.RunWithOutput(ctx, out)
}
