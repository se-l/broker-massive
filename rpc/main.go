package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	massivews "github.com/massive-com/client-go/v3/websocket"

	"example/calibration"
	"example/internal/telemetry"
	pb "example/rpc/gen/massive/v1"
)

type rpcConfig struct {
	addr             string
	apiKey           string
	baseURL          string
	feed             massivews.Feed
	trinoURL         string
	trinoCatalog     string
	trinoSchema      string
	snapshotTable    string
	snapshotExchange string
	recorderSink     string
	defaultInterval  time.Duration
	chainTTL         time.Duration
	watchEnabled     bool
}

func loadRPCConfig() (rpcConfig, error) {
	cfg := rpcConfig{
		addr:             env("RPC_ADDR", ":9090"),
		apiKey:           env("MASSIVE_API_KEY", ""),
		baseURL:          env("MASSIVE_BASE_URL", defaultBaseURL),
		feed:             parseFeed(env("MASSIVE_FEED", "RealTime")),
		trinoURL:         env("TRINO_URL", "http://127.0.0.1:18080"),
		trinoCatalog:     env("TRINO_CATALOG", "r2"),
		trinoSchema:      env("TRINO_SCHEMA", "market"),
		snapshotTable:    env("SNAPSHOT_TABLE", "r2.market.option_quote_snapshot"),
		snapshotExchange: env("SNAPSHOT_EXCHANGE", "massive.snapshots"),
		recorderSink:     env("RECORDER_SINK", "amqp"),
		defaultInterval:  time.Duration(envInt("RECORDER_DEFAULT_INTERVAL", 600)) * time.Second,
		chainTTL:         time.Duration(envInt("CHAIN_CACHE_TTL", 30)) * time.Second,
		watchEnabled:     envBool("WATCH_ENABLED", true),
	}
	if cfg.apiKey == "" {
		return cfg, errors.New("MASSIVE_API_KEY is required")
	}
	if !qualifiedTable.MatchString(cfg.snapshotTable) {
		return cfg, fmt.Errorf("SNAPSHOT_TABLE %q is not catalog.schema.table", cfg.snapshotTable)
	}
	return cfg, nil
}

func parseSource(s string) int32 {
	switch s {
	case "replay":
		return 2
	case "replay-vendor":
		return 1
	default:
		return 0
	}
}

func parseRFC3339NS(s string) int64 {
	if s == "" {
		return 0
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0
	}
	return t.UnixNano()
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
	}
	return def
}

func parseFeed(s string) massivews.Feed {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "realtime", "real_time", "real-time", "socket":
		return massivews.RealTime
	case "delayed":
		return massivews.Delayed
	}
	if strings.HasPrefix(s, "wss://") {
		return massivews.Feed(s)
	}
	return massivews.RealTime
}

func main() {
	// distroless has no curl; the container healthcheck calls the binary.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		url := "http://127.0.0.1" + env("INJECTOR_HEALTH_ADDR", ":8081") + "/readyz"
		resp, err := http.Get(url)
		if err != nil || resp.StatusCode != http.StatusOK {
			os.Exit(1)
		}
		_ = resp.Body.Close()
		os.Exit(0)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mode := strings.ToLower(env("RPC_MODE", "server"))
	if strings.EqualFold(os.Getenv("ONESHOT_CAPTURE"), "1") && mode == "server" {
		mode = "oneshot"
	}

	// Calibration owns its own slog + telemetry lifecycle.
	if mode == "calibration" {
		if err := calibration.Main(nil); err != nil {
			fmt.Fprintf(os.Stderr, "calibration terminated: %v\n", err)
			os.Exit(1)
		}
		return
	}

	tele, terr := telemetry.Init(ctx, mode)
	log := logrus.New()
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.InfoLevel)
	if terr != nil {
		log.WithError(terr).Warn("OTLP logging disabled")
	} else if h := tele.LogrusHook(); h != nil {
		log.AddHook(h)
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tele.Shutdown(sctx)
	}()

	switch mode {
	case "injector":
		cfg, err := loadInjectorConfig()
		if err != nil {
			log.WithError(err).Fatal("load injector config")
		}
		if err := runInjector(ctx, cfg, log); err != nil && !errors.Is(err, context.Canceled) {
			log.WithError(err).Fatal("injector terminated")
		}
		return

	case "oneshot":
		rc, err := NewCLIRecorder()
		if err != nil {
			log.WithError(err).Fatal("oneshot recorder")
		}
		defer rc.Close()
		if h := tele.LogrusHook(); h != nil {
			rc.log.AddHook(h)
		}
		if t := env("ONESHOT_TABLE", ""); t != "" {
			rc.SetTable(t)
		}
		startNS, endNS := parseRFC3339NS(os.Getenv("ONESHOT_START")), parseRFC3339NS(os.Getenv("ONESHOT_END"))
		res, err := rc.Capture(ctx, strings.ToUpper(env("ONESHOT_UNDERLYING", "")),
			parseSource(env("ONESHOT_SOURCE", "live")), startNS, endNS)
		if err != nil {
			log.WithError(err).Fatal("capture")
		}
		log.WithFields(logrus.Fields{
			"underlying": res.Underlying, "rows": res.Rows, "snapshot_ns": res.SnapshotNS,
			"window_end": time.Unix(0, res.SnapshotNS).UTC().Format(time.RFC3339),
		}).Info("capture complete")
		return

	case "server":
		cfg, err := loadRPCConfig()
		if err != nil {
			log.WithError(err).Fatal("load config")
		}
		if err := runRPC(ctx, cfg, log); err != nil && !errors.Is(err, context.Canceled) {
			log.WithError(err).Fatal("rpc terminated")
		}
		return

	default:
		log.Fatalf("unknown RPC_MODE %q (want server|injector|calibration|oneshot)", mode)
	}
}

func runRPC(ctx context.Context, cfg rpcConfig, log *logrus.Logger) error {
	vendor := NewVendor(cfg.apiKey, cfg.baseURL)
	sink := NewTrinoSink(cfg.trinoURL, cfg.trinoCatalog, cfg.trinoSchema)
	brokerURL, err := amqpURL()
	if err != nil {
		return err
	}
	pub := NewPublisher(brokerURL, cfg.snapshotExchange, log)
	defer pub.Close()
	data := NewDataServer(vendor, cfg.chainTTL)
	replay := NewReplaySource(sink, env("REPLAY_MARKET_TABLE", cfg.trinoCatalog+"."+cfg.trinoSchema))
	rec := NewRecorder(vendor, replay, sink, pub, cfg.recorderSink, cfg.snapshotTable, cfg.defaultInterval, log)

	lis, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.addr, err)
	}

	srv := grpc.NewServer(
		grpc.MaxSendMsgSize(16<<20),
		grpc.MaxRecvMsgSize(16<<20),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 60 * time.Second, Timeout: 20 * time.Second}),
	)
	pb.RegisterMassiveDataServer(srv, data)
	pb.RegisterRecorderServer(srv, rec)

	var watch *WatchServer
	if cfg.watchEnabled {
		watch = NewWatchServer(cfg.apiKey, cfg.feed, log)
		pb.RegisterEquityWatchServer(srv, watch)
	} else {
		log.Warn("equity watch disabled (WATCH_ENABLED=false)")
	}

	hs := health.NewServer()
	healthpb.RegisterHealthServer(srv, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	reflection.Register(srv)

	// Surface an unreachable Trino now, but do not take the data plane down
	// with it; the recorder will retry EnsureTable on Start. In amqp mode the
	// injector owns the table.
	if cfg.recorderSink != "amqp" {
		go func() {
			c, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if err := sink.EnsureTable(c, cfg.snapshotTable); err != nil {
				log.WithError(err).Warn("snapshot table not ready")
				return
			}
			log.WithField("table", cfg.snapshotTable).Info("snapshot table ready")
		}()
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(lis) }()
	log.WithFields(logrus.Fields{
		"addr": cfg.addr, "watch": cfg.watchEnabled,
		"sink": cfg.recorderSink, "exchange": cfg.snapshotExchange,
	}).Info("massive rpc serving")

	// Compose-driven producer: setting RECORDER_UNDERLYING starts one recording on boot.
	// Empty (the default) keeps the service a pure gRPC data plane; Recorder/Start still works.
	if u := normalizeUnderlying(env("RECORDER_UNDERLYING", "")); u != "" {
		req := &pb.StartRequest{
			Underlying:      u,
			IntervalSeconds: int32(envInt("RECORDER_INTERVAL_SECONDS", int(cfg.defaultInterval/time.Second))),
			EndNs:           parseRFC3339NS(env("RECORDER_END", "")),
			Table:           env("RECORDER_TABLE", ""),
			Source:          pb.ChainSource(parseSource(env("RECORDER_SOURCE", "live"))),
			StartNs:         parseRFC3339NS(env("RECORDER_START", "")),
			WindowSeconds:   int64(envInt("RECORDER_WINDOW_SECONDS", 0)),
			Pacer:           envBool("RECORDER_PACER", false),
		}
		if _, err := rec.Start(ctx, req); err != nil {
			log.WithError(err).WithField("underlying", u).Error("auto-start recording")
		} else {
			log.WithFields(logrus.Fields{
				"underlying": u, "interval_s": req.IntervalSeconds,
			}).Info("auto-started recording")
		}
	}

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			return err
		}
	}

	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	rec.StopAll()
	if watch != nil {
		watch.Close()
	}
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		srv.Stop()
	}
	return nil
}
