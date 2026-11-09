package main

import (
	"context"
	"fmt"

	"github.com/sirupsen/logrus"
)

// CLIRecorder is the one-shot capture used by -capture and by
// internal/integration (built here). It reuses the server's composition (vendor, replay
// source, publisher, Trino sink) without starting a gRPC listener.
type CLIRecorder struct {
	Vendor *Vendor
	Sink   *TrinoSink
	Replay *ReplaySource
	Pub    *Publisher
	cfg    rpcConfig
	log    *logrus.Logger
}

// CaptureResult is what a single capture produced.
type CaptureResult struct {
	Underlying string
	SnapshotNS int64
	Rows       int64
}

func (r *CLIRecorder) SetTable(t string) { r.cfg.snapshotTable = t }
func (r *CLIRecorder) SetSink(m string)  { r.cfg.recorderSink = m }
func (r *CLIRecorder) Close()            { r.Pub.Close() }

// NewCLIRecorder builds the capture stack from the environment, exactly as
// RPC_MODE=server does.
func NewCLIRecorder() (*CLIRecorder, error) {
	cfg, err := loadRPCConfig()
	if err != nil {
		return nil, err
	}
	vendor := NewVendor(cfg.apiKey, cfg.baseURL)
	sink := NewTrinoSink(cfg.trinoURL, cfg.trinoCatalog, cfg.trinoSchema)
	url, err := amqpURL()
	if err != nil {
		return nil, err
	}
	log := logrus.New()
	log.SetFormatter(&logrus.JSONFormatter{})
	return &CLIRecorder{
		Vendor: vendor,
		Sink:   sink,
		Replay: NewReplaySource(sink, marketCatalog(cfg)),
		Pub:    NewPublisher(url, cfg.snapshotExchange, log),
		cfg:    cfg,
		log:    log,
	}, nil
}

func marketCatalog(cfg rpcConfig) string {
	if v := env("REPLAY_MARKET_TABLE", ""); v != "" {
		return v
	}
	return cfg.trinoCatalog + "." + cfg.trinoSchema
}

// Capture performs one capture and prints nothing; the caller reports.
func (r *CLIRecorder) Capture(ctx context.Context, underlying string, src int32, startNS, endNS int64) (CaptureResult, error) {
	rec := NewRecorder(r.Vendor, r.Replay, r.Sink, r.Pub, r.cfg.recorderSink, r.cfg.snapshotTable, r.cfg.defaultInterval, r.log)
	rows, ts, err := rec.snapshotFor(ctx, underlying, r.cfg.snapshotTable, src, startNS, endNS)
	if err != nil {
		return CaptureResult{}, err
	}
	if rows == 0 {
		return CaptureResult{}, fmt.Errorf("captured 0 rows for %s", underlying)
	}
	return CaptureResult{Underlying: underlying, SnapshotNS: ts, Rows: rows}, nil
}

// VendorChain is exposed for tests that need the live path without a capture.
func (r *CLIRecorder) VendorChain(ctx context.Context, underlying string) ([]ChainRow, error) {
	return r.Vendor.ChainRows(ctx, underlying)
}
