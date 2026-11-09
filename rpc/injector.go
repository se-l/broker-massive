package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

type injectorConfig struct {
	amqpURL    string
	exchange   string
	queue      string
	binding    string
	dlx        string
	dlq        string
	table      string
	trinoURL   string
	catalog    string
	schema     string
	prefetch   int
	healthAddr string
}

func loadInjectorConfig() (injectorConfig, error) {
	u, err := amqpURL()
	if err != nil {
		return injectorConfig{}, err
	}
	cfg := injectorConfig{
		amqpURL:    u,
		exchange:   env("SNAPSHOT_EXCHANGE", "massive.snapshots"),
		queue:      env("INJECTOR_QUEUE", "trino.injector.snapshots"),
		binding:    env("INJECTOR_BINDING", "options.chain.*"),
		dlx:        env("INJECTOR_DLX", "massive.snapshots.dlx"),
		dlq:        env("INJECTOR_DLQ", "massive.snapshots.dlq"),
		table:      env("SNAPSHOT_TABLE", "r2.market.option_quote_snapshot"),
		trinoURL:   env("TRINO_URL", "http://127.0.0.1:18080"),
		catalog:    env("TRINO_CATALOG", "r2"),
		schema:     env("TRINO_SCHEMA", "market"),
		prefetch:   envInt("INJECTOR_PREFETCH", 1),
		healthAddr: env("INJECTOR_HEALTH_ADDR", ":8081"),
	}
	if !qualifiedTable.MatchString(cfg.table) {
		return cfg, fmt.Errorf("SNAPSHOT_TABLE %q is not catalog.schema.table", cfg.table)
	}
	if cfg.prefetch < 1 {
		cfg.prefetch = 1
	}
	return cfg, nil
}

type injectorHealth struct {
	mu        sync.Mutex
	connected bool
	consumed  int64
	rows      int64
	failed    int64
	lastNS    int64
}

func (h *injectorHealth) setConnected(v bool) {
	h.mu.Lock()
	h.connected = v
	h.mu.Unlock()
}

func (h *injectorHealth) record(rows int64, ok bool, ts int64) {
	h.mu.Lock()
	h.consumed++
	if ok {
		h.rows += rows
		h.lastNS = ts
	} else {
		h.failed++
	}
	h.mu.Unlock()
}

func (h *injectorHealth) snapshot() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	return map[string]any{
		"ok":              true,
		"connected":       h.connected,
		"consumed":        h.consumed,
		"inserted_rows":   h.rows,
		"failed":          h.failed,
		"last_message_ns": h.lastNS,
	}
}

func runInjector(ctx context.Context, cfg injectorConfig, log *logrus.Logger) error {
	health := &injectorHealth{}
	go serveInjectorHealth(ctx, cfg.healthAddr, health, log)

	for {
		err := injectorSession(ctx, cfg, log, health)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			log.WithError(err).Warn("injector session ended; reconnecting")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func injectorSession(ctx context.Context, cfg injectorConfig, log *logrus.Logger, health *injectorHealth) error {
	conn, err := amqp.DialConfig(cfg.amqpURL, amqp.Config{
		Properties: amqp.Table{"connection_name": "massive-trino-injector"},
	})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	defer conn.Close()
	health.setConnected(true)
	defer health.setConnected(false)

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(cfg.exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", cfg.exchange, err)
	}
	if err := ch.ExchangeDeclare(cfg.dlx, "fanout", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlx %s: %w", cfg.dlx, err)
	}
	if _, err := ch.QueueDeclare(cfg.dlq, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlq %s: %w", cfg.dlq, err)
	}
	if err := ch.QueueBind(cfg.dlq, "", cfg.dlx, false, nil); err != nil {
		return fmt.Errorf("bind dlq: %w", err)
	}
	if _, err := ch.QueueDeclare(cfg.queue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    cfg.dlx,
		"x-dead-letter-routing-key": "failed",
	}); err != nil {
		return fmt.Errorf("declare queue %s: %w", cfg.queue, err)
	}
	if err := ch.QueueBind(cfg.queue, cfg.binding, cfg.exchange, false, nil); err != nil {
		return fmt.Errorf("bind %s to %s: %w", cfg.queue, cfg.binding, err)
	}
	if err := ch.Qos(cfg.prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}

	sink := NewTrinoSink(cfg.trinoURL, cfg.catalog, cfg.schema)
	ensureCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = sink.EnsureTable(ensureCtx, cfg.table)
	cancel()
	if err != nil {
		return fmt.Errorf("ensure table: %w", err)
	}

	deliveries, err := ch.Consume(cfg.queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	log.WithFields(logrus.Fields{
		"queue": cfg.queue, "binding": cfg.binding, "table": cfg.table, "prefetch": cfg.prefetch,
	}).Info("injector consuming snapshots")

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			underlying, ts, err := messageMeta(d)
			if err != nil {
				log.WithError(err).Error("snapshot message has no usable metadata")
				health.record(0, false, 0)
				_ = d.Nack(false, false)
				continue
			}
			rows, n, err := decodeChainIPC(d.Body)
			if err != nil {
				log.WithError(err).WithField("underlying", underlying).Error("decode snapshot")
				health.record(0, false, ts)
				_ = d.Nack(false, false)
				continue
			}
			mctx, mcancel := context.WithTimeout(ctx, 5*time.Minute)
			inserted, err := sink.Insert(mctx, cfg.table, underlying, ts, rows)
			mcancel()
			if err != nil {
				log.WithError(err).WithFields(logrus.Fields{
					"underlying": underlying, "rows": n, "inserted": inserted,
				}).Error("insert snapshot")
				health.record(n, false, ts)
				_ = d.Nack(false, false)
				continue
			}
			if err := d.Ack(false); err != nil {
				log.WithError(err).Warn("ack")
			}
			health.record(n, true, ts)
			log.WithFields(logrus.Fields{
				"underlying": underlying, "rows": n, "snapshot_ts_ns": ts,
			}).Info("snapshot inserted")
		}
	}
}

func messageMeta(d amqp.Delivery) (string, int64, error) {
	underlying, _ := d.Headers["underlying"].(string)
	if underlying == "" {
		return "", 0, errors.New("missing underlying header")
	}
	ts, ok := asInt64(d.Headers["snapshot_ts_ns"])
	if !ok || ts == 0 {
		return "", 0, errors.New("missing snapshot_ts_ns header")
	}
	return underlying, ts, nil
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	case uint64:
		return int64(n), true
	case float64:
		return int64(n), true
	case string:
		var out int64
		if _, err := fmt.Sscan(n, &out); err == nil {
			return out, true
		}
	}
	return 0, false
}

func serveInjectorHealth(ctx context.Context, addr string, h *injectorHealth, log *logrus.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(h.snapshot())
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		st := h.snapshot()
		w.Header().Set("Content-Type", "application/json")
		if connected, _ := st["connected"].(bool); !connected {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.WithError(err).Error("injector health server")
	}
}
