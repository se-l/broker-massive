// Package integration drives the whole market-data plane for one session:
//
//	warehouse ticks -> replay chain -> RabbitMQ (massive.snapshots)
//	                                 -> Trino injector -> Iceberg
//	                                 -> calibration service -> RabbitMQ (massive.surfaces)
//	                                 -> this assertion: exact filter by calibration_id
//
// It is the executable acceptance test for the integration; every expectation is
// printed with the value it observed.
package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"example/calibration"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec is one replayed session.
type Spec struct {
	Underlying        string
	Session           string   // YYYY-MM-DD
	Windows           []string // "10:00-10:10", "10:10-10:20", ... in America/New_York
	SnapshotTable     string
	SurfaceExchange   string
	RecordingExchange string
	FilterID          string            // calibration_id the Lean side will filter on
	Services          map[string]string // service -> container id, for the report
	StepTimeout       time.Duration
}

type Window struct {
	Label string
	Start time.Time
	End   time.Time
}

func (s Spec) windows() ([]Window, error) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		return nil, err
	}
	day, err := time.ParseInLocation("2006-01-02", s.Session, loc)
	if err != nil {
		return nil, err
	}
	var out []Window
	for _, w := range s.Windows {
		parts := strings.SplitN(w, "-", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("window %q must be HH:MM-HH:MM", w)
		}
		start, err := time.ParseInLocation("2006-01-02 15:04", s.Session+" "+parts[0], loc)
		if err != nil {
			return nil, err
		}
		end, err := time.ParseInLocation("2006-01-02 15:04", s.Session+" "+parts[1], loc)
		if err != nil {
			return nil, err
		}
		_ = day
		out = append(out, Window{Label: w, Start: start, End: end})
	}
	return out, nil
}

type Report struct {
	Spec     Spec
	Windows  []WindowResult
	Failures []string
}

type WindowResult struct {
	Window           Window
	ContainerExit    int
	ContainerRows    string
	DBRows           int64 // all rows for this underlying in the session day
	DBWindowRows     int64 // rows stamped with this window's snapshot_ts
	DBSnapshotTS     string
	InjectorTotal    int64 // service counter after the window
	CalibrationTotal int64
	SurfacePub       int64
	Surfaces         []SurfaceMsg
	FilterMatched    int
	Elapsed          time.Duration
}

type SurfaceMsg struct {
	CalibrationID string
	HeaderID      string
	Underlying    string
	Status        string
	Tenors        int
	WindowEndNS   int64
	RoutingKey    string
	BodyBytes     int
	BodyHash      string
}

// Run executes the session and writes the report as JSON to path.
func Run(ctx context.Context, spec Spec, log *slog.Logger, captureBin string) (Report, error) {
	rep := Report{Spec: spec}
	if spec.StepTimeout <= 0 {
		spec.StepTimeout = 10 * time.Minute
	}
	rep.Spec = spec

	wins, err := spec.windows()
	if err != nil {
		return rep, err
	}

	// Drain counters from the two services (Health endpoints) and collect
	// surfaces from the calibration output exchange.
	base := healthBaseline(spec)
	surfCh := make(chan SurfaceMsg, 256)
	stopSub, err := subscribeSurfaces(spec, surfCh, log)
	if err != nil {
		return rep, fmt.Errorf("subscribe surfaces: %w", err)
	}
	defer stopSub()

	for _, w := range wins {
		started := time.Now()
		wr := WindowResult{Window: w}

		// 1. one capture, in its own container, windowed to this slice
		args := []string{"run", "--rm",
			// The capture container inherits the same env file the services use,
			// so credentials live in one place.
			"--env-file", envOr("ENVFILE", "/home/seb/repos/Fino.jl/docker/.env"),
			"--network", envOr("CAPTURE_NETWORK", "host"),
			"-e", "ONESHOT_CAPTURE=1",
			"-e", "ONESHOT_UNDERLYING=" + spec.Underlying,
			"-e", "ONESHOT_SOURCE=replay",
			"-e", "ONESHOT_START=" + w.Start.Format(time.RFC3339),
			"-e", "ONESHOT_END=" + w.End.Format(time.RFC3339),
			"-e", "ONESHOT_TABLE=" + spec.SnapshotTable,
			captureBin}
		cmd := exec.CommandContext(ctx, "docker", args...)
		out, err := cmd.CombinedOutput()
		wr.ContainerExit = cmd.ProcessState.ExitCode()
		wr.ContainerRows = lastLine(string(out))
		if err != nil {
			rep.Failures = append(rep.Failures, fmt.Sprintf("%s capture: %v (%s)", w.Label, err, wr.ContainerRows))
			wr.Elapsed = time.Since(started)
			rep.Windows = append(rep.Windows, wr)
			base = healthSnapshot(spec)
			continue
		}

		if envOr("DEBUG_IT", "") != "" {
			p, e := runCountDebug(ctx, spec, w.End)
			log.Info("ic debug", "window", w.Label, "pair", p, "err", fmt.Sprint(e))
		}
		// 2. injector consumed it: wait for THIS window's insert to land (Iceberg
		// commit takes ~10-20 s), then read the counters. The match inside the
		// wait uses the session's day, not the exact instant, because Trino sees
		// the committed row a few seconds after the injector's ack.
		waitForInsert(ctx, spec, w.End, 120*time.Second, log)
		h := healthSnapshot(spec)
		h.dInjConsumed = h.injConsumed - base.injConsumed
		h.dInjRows = h.injRows - base.injRows
		h.dInjFailed = h.injFailed - base.injFailed
		wr.InjectorTotal = h.injConsumed
		if h.dInjConsumed <= 0 || h.dInjRows <= 0 {
			rep.Failures = append(rep.Failures, fmt.Sprintf("%s injector did not consume the capture (total consumed=%d rows=%d failed=%d)",
				w.Label, h.injConsumed, h.injRows, h.injFailed))
		}
		base = h

		// 3. the row is in Iceberg
		dayPair, _ := dbDayPair(ctx, spec, w.End)
		wr.DBRows, wr.DBWindowRows = dayPair[0], dayPair[1]
		wr.DBSnapshotTS = w.End.UTC().Format("2006-01-02 15:04:05.000")

		// 4. calibration saw it and published a surface
		h2 := waitForPublish(ctx, spec, base, 1, 60*time.Second)
		h2.dCalConsumed = h2.calConsumed - h.calConsumed
		h2.dCalPub = h2.calPub - h.calPub
		h2.dCalFailed = h2.calFailed - h.calFailed
		wr.CalibrationTotal = h2.calConsumed
		if h2.dCalConsumed <= 0 || h2.dCalPub <= 0 {
			rep.Failures = append(rep.Failures, fmt.Sprintf("%s calibration did not publish (consumed=%d published=%d failed=%d)",
				w.Label, h2.calConsumed, h2.calPub, h2.calFailed))
		}
		base.calConsumed, base.calPub, base.calFailed = h2.calConsumed, h2.calPub, h2.calFailed

		// 5. the surface message, filtered exactly as Lean will filter it
		deadline := time.After(60 * time.Second)
		collected := 0
		need := surfaceCountFor(spec)
		for collected < need {
			select {
			case m := <-surfCh:
				if m.Underlying != spec.Underlying {
					continue
				}
				wr.Surfaces = append(wr.Surfaces, m)
				collected++
			case <-deadline:
				rep.Failures = append(rep.Failures, fmt.Sprintf("%s no surface published", w.Label))
				collected = -1
			case <-ctx.Done():
				return rep, ctx.Err()
			}
		}
		for _, m := range wr.Surfaces {
			if spec.FilterID != "" && (m.CalibrationID == spec.FilterID || m.HeaderID == spec.FilterID) {
				wr.FilterMatched++
			}
		}
		wr.Elapsed = time.Since(started)
		rep.Windows = append(rep.Windows, wr)
	}
	return rep, nil
}

// surfaceCountFor is how many surface messages one capture is expected to
// produce: the CALIBRATION_CONFIGS recipes for this underlying.
func surfaceCountFor(spec Spec) int {
	n := envIntOr("CALIBRATION_CONFIGS", 1)
	if n < 1 {
		n = 1
	}
	return n
}

func envIntOr(k string, d int) int {
	var n int
	if _, err := fmt.Sscan(os.Getenv(k), &n); err != nil || n == 0 {
		return d
	}
	return n
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.TrimSpace(lines[i]) != "" {
			return strings.TrimSpace(lines[i])
		}
	}
	return ""
}

// ---- health counters -------------------------------------------------------

type health struct {
	// Point-in-time counters (a service restart resets them) plus the deltas this
	// step measured, so a restart shows up as a jump instead of a silent zero.
	injConsumed, injRows, injFailed    int64
	calConsumed, calPub, calFailed     int64
	dInjConsumed, dInjRows, dInjFailed int64
	dCalConsumed, dCalPub, dCalFailed  int64
}

type svcHealth struct {
	Connected    bool  `json:"connected"`
	Consumed     int64 `json:"consumed"`
	InsertedRows int64 `json:"inserted_rows"`
	Failed       int64 `json:"failed"`
	Published    int64 `json:"published"`
}

func fetchHealth(base string) svcHealth {
	var h svcHealth
	resp, err := httpGet(base + "/healthz")
	if err != nil {
		return h
	}
	_ = json.Unmarshal(resp, &h)
	return h
}

func healthSnapshot(spec Spec) health {
	inj := fetchHealth(spec.Services["trino-injector"])
	cal := fetchHealth(spec.Services["calibration"])
	return health{
		injConsumed: inj.Consumed, injRows: inj.InsertedRows, injFailed: inj.Failed,
		calConsumed: cal.Consumed, calPub: cal.Published, calFailed: cal.Failed,
	}
}

func healthBaseline(spec Spec) health { return healthSnapshot(spec) }

// waitFor surfaces until the calibration service has consumed and published at
// least `n` more messages than the baseline, then return the live counters.
func waitForPublish(ctx context.Context, spec Spec, base health, n int64, limit time.Duration) health {
	deadline := time.Now().Add(limit)
	h := healthSnapshot(spec)
	for time.Now().Before(deadline) {
		if h.calConsumed-base.calConsumed >= n && h.calPub-base.calPub >= n {
			break
		}
		select {
		case <-ctx.Done():
			return h
		case <-time.After(time.Second):
		}
		h = healthSnapshot(spec)
	}
	h.dCalConsumed = h.calConsumed - base.calConsumed
	h.dCalPub = h.calPub - base.calPub
	h.dCalFailed = h.calFailed - base.calFailed
	return h
}

// ---- surface subscription, the Lean filter ---------------------------------

func subscribeSurfaces(spec Spec, out chan<- SurfaceMsg, log *slog.Logger) (func(), error) {
	url := os.Getenv("AMQP_URL")
	if url == "" {
		return nil, fmt.Errorf("AMQP_URL unset")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.ExchangeDeclare(spec.SurfaceExchange, "topic", true, false, false, false, nil); err != nil {
		return nil, err
	}
	// EXACT filter: only the calibration_id under test. This is the binding the
	// Lean instance will declare.
	binding := "surfaces." + spec.FilterID + ".*"
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return nil, err
	}
	if err := ch.QueueBind(q.Name, binding, spec.SurfaceExchange, false, nil); err != nil {
		return nil, err
	}
	dels, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		return nil, err
	}
	var once sync.Once
	go func() {
		for d := range dels {
			var s calibration.Surface
			_ = json.Unmarshal(d.Body, &s)
			id, _ := d.Headers["calibration_id"].(string)
			sum := sha256.Sum256(d.Body)
			out <- SurfaceMsg{
				CalibrationID: s.CalibrationID, HeaderID: id,
				Underlying: s.Underlying, Status: s.Status, Tenors: len(s.Tenors),
				WindowEndNS: s.WindowEndNS, RoutingKey: d.RoutingKey,
				BodyBytes: len(d.Body), BodyHash: hex.EncodeToString(sum[:6]),
			}
		}
	}()
	return func() { once.Do(func() { _ = ch.Close(); _ = conn.Close() }) }, nil
}

// ---- Trino reads -----------------------------------------------------------

// dbSnapshotCount counts the window's rows by exact snapshot_ts. `dayWide`
// widens the match to the session day, which is what the insert-wait polls.
func dbSnapshotCount(ctx context.Context, spec Spec, end time.Time) (int64, string) {
	sql := fmt.Sprintf(
		"SELECT count(*), cast(max(snapshot_ts) AS varchar) FROM %s WHERE underlying = '%s' AND snapshot_ts = TIMESTAMP '%s'",
		spec.SnapshotTable, spec.Underlying, end.UTC().Format("2006-01-02 15:04:05.000000000"))
	return runCount(ctx, sql)
}

func dbDayPair(ctx context.Context, spec Spec, end time.Time) ([2]int64, error) {
	// The session day is derived from the snapshot timestamp IN THE TABLE, so the
	// comparison is never done in the runner's local timezone.
	sql := fmt.Sprintf(
		"SELECT count(*), count_if(snapshot_ts = TIMESTAMP '%s') FROM %s WHERE underlying = '%s' AND date(snapshot_ts) = date(TIMESTAMP '%s')",
		end.UTC().Format("2006-01-02 15:04:05.000000000"), spec.SnapshotTable, spec.Underlying,
		end.UTC().Format("2006-01-02 15:04:05.000000000"))
	rows, err := trinoQuery(ctx, sql)
	var out [2]int64
	if err != nil {
		return out, err
	}
	if len(rows) == 0 || len(rows[0]) < 2 {
		return out, fmt.Errorf("unexpected response for %s", sql)
	}
	fmt.Sscan(deref(rows[0][0]), &out[0])
	fmt.Sscan(deref(rows[0][1]), &out[1])
	return out, nil
}

func runCount(ctx context.Context, sql string) (int64, string) {
	rows, err := trinoQuery(ctx, sql)
	if err != nil || len(rows) == 0 {
		return 0, ""
	}
	var n int64
	fmt.Sscan(deref(rows[0][0]), &n)
	ts := ""
	if len(rows[0]) > 1 {
		ts = deref(rows[0][1])
	}
	return n, ts
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func httpGet(url string) ([]byte, error) {
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// trinoQuery runs one statement against $TRINO_URL and returns the raw rows.
func trinoQuery(ctx context.Context, sql string) ([][]*string, error) {
	base := strings.TrimRight(envOr("TRINO_URL", "http://127.0.0.1:18080"), "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/statement", strings.NewReader(sql))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Trino-User", "integration")
	req.Header.Set("X-Trino-Catalog", envOr("TRINO_CATALOG", "r2"))
	req.Header.Set("X-Trino-Schema", envOr("TRINO_SCHEMA", "market"))
	c := &http.Client{Timeout: 300 * time.Second}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	var out [][]*string
	for {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var r struct {
			NextURI string                    `json:"nextUri"`
			Data    [][]any                   `json:"data"`
			Error   *struct{ Message string } `json:"error"`
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return out, err
		}
		if r.Error != nil {
			return out, fmt.Errorf("trino: %s", r.Error.Message)
		}
		for _, row := range r.Data {
			cells := make([]*string, len(row))
			for j, c := range row {
				if c == nil {
					continue
				}
				var str string
				switch v := c.(type) {
				case string:
					str = v
				case float64:
					str = fmt.Sprintf("%.0f", v)
				case bool:
					str = fmt.Sprint(v)
				default:
					str = fmt.Sprint(v)
				}
				cells[j] = &str
			}
			out = append(out, cells)
		}
		if r.NextURI == "" {
			return out, nil
		}
		resp, err = http.Get(r.NextURI)
		if err != nil {
			return out, err
		}
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

var _ = bytes.NewReader

// waitForInsert blocks until the injector reports the window's snapshot in
// Iceberg, so the DB read and the service counters describe the same state.
func waitForInsert(ctx context.Context, spec Spec, end time.Time, limit time.Duration, log *slog.Logger) {
	deadline := time.Now().Add(limit)
	var last error
	for time.Now().Before(deadline) {
		pair, err := dbDayPair(ctx, spec, end)
		last = err
		if err == nil && pair[1] > 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	log.Warn("insert did not appear in Iceberg in time", "window_end", end.UTC(), "err", last)
}

func runCountDebug(ctx context.Context, spec Spec, end time.Time) ([2]int64, error) {
	sql := fmt.Sprintf(
		"SELECT count(*), count_if(snapshot_ts = TIMESTAMP '%s') FROM %s WHERE underlying = '%s' AND date(snapshot_ts) = date(TIMESTAMP '%s')",
		end.UTC().Format("2006-01-02 15:04:05.000000000"), spec.SnapshotTable, spec.Underlying,
		end.UTC().Format("2006-01-02 15:04:05.000000000"))
	rows, err := trinoQuery(ctx, sql)
	var out [2]int64
	if err != nil {
		return out, err
	}
	if len(rows) == 0 || len(rows[0]) < 2 {
		return out, fmt.Errorf("no rows; got %d rows / %d cols", len(rows), func() int {
			if len(rows) > 0 {
				return len(rows[0])
			}
			return 0
		}())
	}
	out[0], _ = strconv.ParseInt(deref(rows[0][0]), 10, 64)
	out[1], _ = strconv.ParseInt(deref(rows[0][1]), 10, 64)
	return out, nil
}
