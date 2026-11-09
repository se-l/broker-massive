// Command integration-test replays a market session through the whole plane and
// asserts every hop.
//
//	UNDERLYING=PLTR SESSION=2026-10-30 WINDOWS=10:00-10:10,10:10-10:20 \
//	TRINO_INJECTOR_URL=http://127.0.0.1:8081 CALIBRATION_URL=http://127.0.0.1:8082 \
//	AMQP_URL=amqp://rabbit:***@127.0.0.1:5672/dev \
//	go run ./cmd/integration-test -capture-image massive-rpc:test -out report.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"example/calibration"
	"example/internal/integration"
)

func main() {
	captureImage := flag.String("capture-image", "massive-rpc:test", "image with ONESHOT_CAPTURE support")
	out := flag.String("out", "integration-report.json", "report path")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	spec := integration.Spec{
		Underlying:        envOr("UNDERLYING", "PLTR"),
		Session:           envOr("SESSION", "2026-10-30"),
		Windows:           strings.Split(envOr("WINDOWS", "10:00-10:10,10:10-10:20"), ","),
		SnapshotTable:     envOr("SNAPSHOT_TABLE", "r2.market.option_quote_snapshot"),
		SurfaceExchange:   envOr("SURFACE_EXCHANGE", "massive.surfaces"),
		RecordingExchange: envOr("RECORDING_EXCHANGE", "massive.snapshots"),
		Services: map[string]string{
			"trino-injector": envOr("TRINO_INJECTOR_URL", "http://127.0.0.1:8081"),
			"calibration":    envOr("CALIBRATION_URL", "http://127.0.0.1:8082"),
		},
		StepTimeout: 10 * time.Minute,
	}
	if id := os.Getenv("FILTER_CALIBRATION_ID"); id != "" {
		spec.FilterID = id
	} else {
		spec.FilterID = calibration.Config{
			Name:           envOr("CALIBRATION_CONFIG_NAME", "raw_svi_provisional"),
			FitVersion:     envOr("CALIBRATION_FIT_VERSION", "go-svi-0.1"),
			WindowMinutes:  atoiOr(envOr("CALIBRATION_WINDOW_MINUTES", "10"), 10),
			MinMoneyness:   -0.5,
			MaxMoneyness:   0.5,
			MinQuotesTenor: atoiOr(envOr("CALIBRATION_MIN_QUOTES_TENOR", "3"), 3),
		}.SurfaceID()
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(len(spec.Windows))*15*time.Minute)
	defer cancel()

	rep, err := integration.Run(ctx, spec, log, *captureImage)
	b, _ := json.MarshalIndent(rep, "", "  ")
	_ = os.WriteFile(*out, b, 0o644)
	if err != nil {
		log.Error("integration run failed", "err", err)
		os.Exit(1)
	}
	fmt.Printf("\nfilter calibration_id = %s\nreport -> %s\n", spec.FilterID, *out)
	failed := len(rep.Failures)
	for _, w := range rep.Windows {
		rows := w.ContainerRows
		if i := strings.Index(rows, "\"rows\":"); i > 0 {
			rows = strings.TrimPrefix(rows[i+len("\"rows\":"):], " ")
			if j := strings.IndexByte(rows, ','); j > 0 {
				rows = rows[:j]
			}
		}
		fmt.Printf("\nwindow %-12s %s\n  capture container exit=%d rows=%s\n  iceberg session rows=%d window rows=%d snapshot_ts=%s\n  injector total consumed=%d   calibration total consumed=%d\n",
			w.Window.Label, w.Window.Start.Format("2006-01-02 15:04 MST"), w.ContainerExit, rows,
			w.DBRows, w.DBWindowRows, w.DBSnapshotTS, w.InjectorTotal, w.CalibrationTotal)
		for _, s := range w.Surfaces {
			fmt.Printf("  surface id=%s header=%s tenors=%d status=%s bytes=%d hash=%s key=%s\n",
				s.CalibrationID, s.HeaderID, s.Tenors, s.Status, s.BodyBytes, s.BodyHash, s.RoutingKey)
		}
		fmt.Printf("  filter matched %d surface message(s)\n", w.FilterMatched)
	}
	for _, f := range rep.Failures {
		fmt.Println("FAIL:", f)
	}
	if failed > 0 {
		os.Exit(1)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func atoiOr(s string, d int) int {
	var n int
	if _, err := fmt.Sscan(s, &n); err != nil {
		return d
	}
	return n
}
