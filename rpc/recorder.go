package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "example/rpc/gen/massive/v1"
)

// Recorder owns one goroutine per active underlying. State is in memory: a
// process restart ends recordings. Dagu re-issues Start on its schedule, which
// is the intended recovery path for now.
type Recorder struct {
	pb.UnimplementedRecorderServer

	mu        sync.Mutex
	recs      map[string]*recording
	vendor    *Vendor
	replay    *ReplaySource
	sink      *TrinoSink
	publisher *Publisher
	mode      string // "amqp" | "trino" | "both"
	log       *logrus.Logger

	defaultTable    string
	defaultInterval time.Duration
	minInterval     time.Duration
}

type recording struct {
	underlying string
	interval   time.Duration
	table      string
	endNS      int64

	cancel context.CancelFunc
	done   chan struct{}

	startedAt    int64
	lastSnapshot int64
	source       int32 // pb.ChainSource
	nextWindowNS int64 // REPLAY: start of the next window
	windowNS     int64 // REPLAY: window length
	snapshots    int64
	rows         int64
	lastErr      string
}

func NewRecorder(v *Vendor, replay *ReplaySource, sink *TrinoSink, pub *Publisher, mode, table string, interval time.Duration, log *logrus.Logger) *Recorder {
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	switch mode {
	case "amqp", "trino", "both":
	default:
		mode = "amqp"
	}
	return &Recorder{
		recs:            make(map[string]*recording),
		vendor:          v,
		replay:          replay,
		sink:            sink,
		publisher:       pub,
		mode:            mode,
		log:             log,
		defaultTable:    table,
		defaultInterval: interval,
		minInterval:     30 * time.Second,
	}
}

func normalizeUnderlying(s string) string { return strings.ToUpper(strings.TrimSpace(s)) }

func (r *Recorder) Start(ctx context.Context, req *pb.StartRequest) (*pb.Recording, error) {
	underlying := normalizeUnderlying(req.Underlying)
	if underlying == "" {
		return nil, status.Error(codes.InvalidArgument, "underlying is required")
	}
	if req.Source != pb.ChainSource_CHAIN_SOURCE_LIVE {
		return nil, status.Error(codes.InvalidArgument,
			"replay sources are retired; the recorder captures live chain snapshots")
	}
	interval := time.Duration(req.IntervalSeconds) * time.Second
	if interval == 0 {
		interval = r.defaultInterval
	}
	if interval < r.minInterval {
		return nil, status.Errorf(codes.InvalidArgument, "interval_seconds must be >= %d", int(r.minInterval/time.Second))
	}
	table := req.Table
	if table == "" {
		table = r.defaultTable
	}
	if !qualifiedTable.MatchString(table) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid table %q", table)
	}
	if r.mode != "amqp" {
		if err := r.sink.EnsureTable(ctx, table); err != nil {
			return nil, status.Errorf(codes.Unavailable, "ensure snapshot table: %v", err)
		}
	}

	r.stop(underlying) // update semantics: Start on an active underlying restarts it

	runCtx, cancel := context.WithCancel(context.Background())
	rec := &recording{
		underlying: underlying,
		interval:   interval,
		table:      table,
		endNS:      req.EndNs,
		cancel:     cancel,
		done:       make(chan struct{}),
		startedAt:  time.Now().UnixNano(),
	}

	r.mu.Lock()
	r.recs[underlying] = rec
	r.mu.Unlock()

	go r.run(runCtx, rec)
	r.log.WithFields(logrus.Fields{"underlying": underlying, "interval": interval.String(), "table": table, "sink": r.mode}).Info("recording started")

	r.mu.Lock()
	defer r.mu.Unlock()
	return r.toPBLocked(rec), nil
}

func (r *Recorder) run(ctx context.Context, rec *recording) {
	defer close(rec.done)
	// An end_ns expiry or a shutdown must not leave a dead recording in Status.
	defer func() {
		r.mu.Lock()
		if cur := r.recs[rec.underlying]; cur == rec {
			delete(r.recs, rec.underlying)
		}
		r.mu.Unlock()
	}()

	take := func() {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		rows, ts, err := r.snapshotFor(sctx, rec.underlying, rec.table, 0, 0, 0)
		r.mu.Lock()
		if err != nil {
			rec.lastErr = err.Error()
			r.log.WithError(err).WithField("underlying", rec.underlying).Error("snapshot failed")
		} else {
			rec.lastErr = ""
			rec.lastSnapshot = ts
			rec.snapshots++
			rec.rows += rows
			r.log.WithFields(logrus.Fields{"underlying": rec.underlying, "rows": rows}).Info("snapshot written")
		}
		r.mu.Unlock()
	}

	// Arm the ticker before the first capture: otherwise every cycle starts
	// `snapshot duration` late and a 10-minute cadence drifts by hours a day.
	ticker := time.NewTicker(rec.interval)
	defer ticker.Stop()
	take()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if rec.endNS > 0 && time.Now().UnixNano() > rec.endNS {
				return
			}
			take()
		}
	}
}

func (r *Recorder) Stop(ctx context.Context, req *pb.StopRequest) (*pb.Recording, error) {
	underlying := normalizeUnderlying(req.Underlying)
	if underlying == "" {
		return nil, status.Error(codes.InvalidArgument, "underlying is required")
	}
	rec := r.stop(underlying)
	if rec == nil {
		return nil, status.Errorf(codes.NotFound, "no recording for %s", underlying)
	}
	r.log.WithField("underlying", underlying).Info("recording stopped")
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.toPBLocked(rec)
	out.Active = false
	return out, nil
}

// StopAll ends every active recording. Used on shutdown.
func (r *Recorder) StopAll() {
	r.mu.Lock()
	keys := make([]string, 0, len(r.recs))
	for k := range r.recs {
		keys = append(keys, k)
	}
	r.mu.Unlock()
	for _, k := range keys {
		r.stop(k)
	}
}

// stop cancels and waits outside the lock; the run goroutine takes the lock to
// update counters, so waiting while holding it would deadlock.
func (r *Recorder) stop(underlying string) *recording {
	r.mu.Lock()
	rec := r.recs[underlying]
	if rec != nil {
		delete(r.recs, underlying)
	}
	r.mu.Unlock()
	if rec == nil {
		return nil
	}
	rec.cancel()
	select {
	case <-rec.done:
	case <-time.After(10 * time.Second):
	}
	return rec
}

func (r *Recorder) Status(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	underlying := normalizeUnderlying(req.Underlying)
	r.mu.Lock()
	defer r.mu.Unlock()
	resp := &pb.StatusResponse{}
	for k, rec := range r.recs {
		if underlying != "" && k != underlying {
			continue
		}
		resp.Recordings = append(resp.Recordings, r.toPBLocked(rec))
	}
	return resp, nil
}

func (r *Recorder) Once(ctx context.Context, req *pb.OnceRequest) (*pb.OnceResult, error) {
	underlying := normalizeUnderlying(req.Underlying)
	if underlying == "" {
		return nil, status.Error(codes.InvalidArgument, "underlying is required")
	}
	if req.Source != pb.ChainSource_CHAIN_SOURCE_LIVE {
		return nil, status.Error(codes.InvalidArgument,
			"replay sources are retired; Once captures the live chain")
	}
	table := req.Table
	if table == "" {
		table = r.defaultTable
	}
	if !qualifiedTable.MatchString(table) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid table %q", table)
	}
	if r.mode != "amqp" {
		if err := r.sink.EnsureTable(ctx, table); err != nil {
			return nil, status.Errorf(codes.Unavailable, "ensure snapshot table: %v", err)
		}
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	rows, ts, err := r.snapshotFor(sctx, underlying, table, 0, 0, 0)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "snapshot: %v", err)
	}
	return &pb.OnceResult{SnapshotTsNs: ts, Rows: int64(rows), Table: table}, nil
}

func (r *Recorder) snapshot(ctx context.Context, underlying, table string, src int32, startNS, endNS int64) (int64, int64, error) {
	return r.snapshotFor(ctx, underlying, table, src, startNS, endNS)
}

// snapshotFor is the one capture path. In LIVE the window arguments are ignored
// and the vendor serves the current chain; in REPLAY the window comes from the
// warehouse; in REPLAY_VENDOR the vendor is asked for today's chain but the
// capture is stamped with the historical window, which is a plausibility check of
// the plumbing only, never a calibratable surface.
func (r *Recorder) snapshotFor(ctx context.Context, underlying, table string, src int32, startNS, endNS int64) (int64, int64, error) {
	captured := time.Now().UnixNano()
	var rows []ChainRow
	respawn := pb.ChainSource(src) == pb.ChainSource_CHAIN_SOURCE_REPLAY

	switch pb.ChainSource(src) {
	case pb.ChainSource_CHAIN_SOURCE_REPLAY:
		if startNS == 0 || endNS <= startNS {
			return 0, captured, fmt.Errorf("replay needs start_ns and end_ns (got %d..%d)", startNS, endNS)
		}
		if r.replay == nil {
			return 0, captured, fmt.Errorf("replay source is not configured (no Trino)")
		}
		rr, err := r.replay.Chain(ctx, underlying, startNS, endNS)
		if err != nil {
			return 0, captured, fmt.Errorf("replay chain: %w", err)
		}
		if len(rr) == 0 {
			return 0, captured, fmt.Errorf("replay chain is empty for %s [%s, %s); check the underlying and window",
				underlying, time.Unix(0, startNS).UTC().Format(time.RFC3339),
				time.Unix(0, endNS).UTC().Format(time.RFC3339))
		}
		rows = rr
		captured = endNS // the window's close is the snapshot time
	case pb.ChainSource_CHAIN_SOURCE_REPLAY_VENDOR:
		liveRows, err := r.vendorChain(ctx, underlying)
		if err != nil {
			return 0, captured, err
		}
		rows = liveRows
		if endNS > startNS {
			captured = endNS
		}
		r.log.Warn("REPLAY_VENDOR: today's chain stamped as historical; for elapsed checks only")
	default:
		liveRows, err := r.vendorChain(ctx, underlying)
		if err != nil {
			return 0, captured, err
		}
		rows = liveRows
	}

	if respawn && len(rows) > 0 && rows[0].UnderlyingPrice == nil {
		// A replay has no vendor underlying price, so every row would carry NULL.
		// One warehouse read per window fills all of them.
		if px, err := r.replay.UnderlyingPrice(ctx, underlying, startNS, endNS); err == nil && px > 0 {
			for i := range rows {
				rows[i].UnderlyingPrice = &px
			}
		} else if err != nil {
			r.log.WithError(err).Warn("replay: no underlying price")
		}
	}

	if r.mode == "amqp" || r.mode == "both" {
		body, n, err := buildChain(rows, captured)
		if err != nil {
			return 0, captured, fmt.Errorf("arrow: %w", err)
		}
		if err := r.publisher.Publish(ctx, underlying, captured, body, n); err != nil {
			return 0, captured, fmt.Errorf("publish: %w", err)
		}
	}
	if r.mode == "trino" || r.mode == "both" {
		n, err := r.sink.Insert(ctx, table, underlying, captured, chainToSnapshot(rows))
		if err != nil {
			return 0, captured, err
		}
		return int64(n), captured, nil
	}
	return int64(len(rows)), captured, nil
}

func (r *Recorder) vendorChain(ctx context.Context, underlying string) ([]ChainRow, error) {
	var rows []ChainRow
	if _, err := r.vendor.Chain(ctx, underlying, 250, func(page []ChainRow) error {
		rows = append(rows, page...)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("vendor chain: %w", err)
	}
	return rows, nil
}

func (r *Recorder) toPBLocked(rec *recording) *pb.Recording {
	return &pb.Recording{
		Underlying:      rec.underlying,
		IntervalSeconds: int32(rec.interval / time.Second),
		Active:          true,
		StartedAtNs:     rec.startedAt,
		LastSnapshotNs:  rec.lastSnapshot,
		Snapshots:       rec.snapshots,
		Rows:            rec.rows,
		LastError:       rec.lastErr,
		EndNs:           rec.endNS,
		Table:           rec.table,
		Sink:            r.mode,
		Source:          pb.ChainSource(rec.source),
		NextWindowNs:    rec.nextWindowNS,
	}
}
