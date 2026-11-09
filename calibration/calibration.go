package calibration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"sync"
	"time"

	"bytes"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	amqp "github.com/rabbitmq/amqp091-go"
)

// ============================================================================
// PROVISIONAL calibration core (package `calibration`).
//
// Fino calibrates with SSVI via `RoseFit` (Julia, src/types/iv_surface.jl):
// B-spline IV curves -> Rose maturity strike->ATM normalization -> global
// Levendorskii theta/rho/psi with butterfly+calendar no-arb constraints.
// Reimplementing that here would be a second product with its own drift. This
// core therefore fits a SIMPLER, clearly-labelled model (SVI on forward moneyness,
// per tenor) so the transport and identity contracts can be exercised end to end.
//
// Contract that IS real: `SurfaceID = "ivs_" + sha256(canonical config)[:12]`.
// That is Fino's identity rule; when the Julia core is swapped in behind this
// service, calibration_id stays the hash every surface row in R2 is keyed by.
// ============================================================================

// Config is one calibration recipe. Only the fields that CHANGE the numbers take
// part in the identity hash; display fields do not (renaming cannot fork data).
type Config struct {
	Name           string  `json:"name"`
	Underlying     string  `json:"underlying"`
	WindowMinutes  int     `json:"window_minutes"`
	FitVersion     string  `json:"fit_version"`
	MinMoneyness   float64 `json:"min_moneyness"`
	MaxMoneyness   float64 `json:"max_moneyness"`
	MinQuotesTenor int     `json:"min_quotes_tenor"`
}

// SurfaceID mirrors Fino's `surface_id(cfg)`: canonical JSON of the behavioural
// fields, sha256, first 12 hex characters, prefixed `ivs_`.
func (c Config) SurfaceID() string {
	canon := map[string]any{
		"fit_version":      c.FitVersion,
		"window_minutes":   c.WindowMinutes,
		"min_moneyness":    c.MinMoneyness,
		"max_moneyness":    c.MaxMoneyness,
		"min_quotes_tenor": c.MinQuotesTenor,
	}
	b, _ := json.Marshal(canon)
	sum := sha256.Sum256(b)
	return "ivs_" + hex.EncodeToString(sum[:])[:12]
}

// TenorFit is one expiry's SVI parameters on total implied variance.
//
//	w(k) = theta * ( 1 + rho*k/sqrt(k^2+psi) )
//
// k is log forward moneyness, w is total variance; theta = ATM total variance.
type TenorFit struct {
	Expiry string  `json:"expiry"`
	T      float64 `json:"T"`
	Theta  float64 `json:"theta"`
	Rho    float64 `json:"rho"`
	Psi    float64 `json:"psi"`
	Fwd    float64 `json:"fwd"`
	N      int     `json:"n"`
	RMSE   float64 `json:"rmse_vol"`
}

// Surface is what gets published: the smoothed parameters plus the identity of
// the R2 row they correspond to.
type Surface struct {
	CalibrationID string     `json:"calibration_id"`
	ConfigName    string     `json:"config_name"`
	Underlying    string     `json:"underlying"`
	WindowStartNS int64      `json:"window_start_ns"`
	WindowEndNS   int64      `json:"window_end_ns"`
	PublishedNS   int64      `json:"published_ns"`
	Spot          float64    `json:"spot"`
	Tenors        []TenorFit `json:"tenors"`
	Status        string     `json:"status"`
	NContracts    int        `json:"n_contracts"`
	NQuotes       int        `json:"n_quotes"`
	FitMS         float64    `json:"fit_ms"`
}

// row is one decoded chain row from the Arrow message.
type row struct {
	symbol  string
	expiry  string
	strike  float64
	isCall  bool
	bid     float64
	ask     float64
	spot    float64
	fwd     float64 // per-strike forward (the payload carries only the spot)
	quoteTS int64
	hasBook bool
}

// DecodeChainIPC reads the recorder's Arrow payload into rows.
func DecodeChainIPC(body []byte) ([]row, int64, error) {
	r, err := ipc.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	defer r.Release()
	var out []row
	var snap int64
	for r.Next() {
		rec := r.Record()
		sym := rec.Column(1).(*array.String)
		bp := rec.Column(4).(*array.Int32)
		bs := rec.Column(5).(*array.Int32)
		ap := rec.Column(7).(*array.Int32)
		as := rec.Column(8).(*array.Int32)
		exp := rec.Column(22).(*array.Date32)
		k := rec.Column(23).(*array.Int32)
		ct := rec.Column(24).(*array.String)
		upx := rec.Column(21).(*array.Int32)
		st := rec.Column(0).(*array.Int64)
		if len(out) == 0 && st.Len() > 0 {
			snap = st.Value(0)
		}
		for i := 0; i < sym.Len(); i++ {
			rr := row{symbol: sym.Value(i)}
			if !exp.IsNull(i) {
				rr.expiry = arrow.Date32(exp.Value(i)).FormattedString()
			}
			if !k.IsNull(i) {
				rr.strike = float64(k.Value(i)) / 10000.0
			}
			if !ct.IsNull(i) {
				rr.isCall = ct.Value(i) == "call"
			}
			if !bp.IsNull(i) && !bs.IsNull(i) && !ap.IsNull(i) && !as.IsNull(i) &&
				bs.Value(i) > 0 && as.Value(i) > 0 {
				rr.bid = float64(bp.Value(i)) / 10000.0
				rr.ask = float64(ap.Value(i)) / 10000.0
				rr.hasBook = rr.ask >= rr.bid && rr.bid > 0
			}
			if !upx.IsNull(i) {
				rr.spot = float64(upx.Value(i)) / 10000.0
			}
			// strike_bp / spot_bp = K/S; the forward is spot_e^0 = spot, so k is
			// log(K/S). Carried per row so a dividend-adjusted forward can be
			// injected later without changing the fit.
			rr.fwd = rr.spot
			out = append(out, rr)
		}
	}
	if err := r.Err(); err != nil {
		return nil, 0, err
	}
	return out, snap, nil
}

var cfgDebug = os.Getenv("CALIBRATION_DEBUG") == "1"

// Fit is the whole calibration of one window.
func Fit(rows []row, cfg Config, windowEnd time.Time) (Surface, error) {
	start := time.Now()
	s := Surface{
		CalibrationID: cfg.SurfaceID(),
		ConfigName:    cfg.Name,
		Underlying:    cfg.Underlying,
		WindowEndNS:   windowEnd.UnixNano(),
		Status:        "failed",
	}
	// Group usable quotes by expiry. Mid price only; a sized book only.
	byExp := map[string][]row{}
	var spot float64
	for _, r := range rows {
		if r.spot > 0 {
			spot = r.spot
		}
		if !r.hasBook || r.expiry == "" || r.strike <= 0 {
			continue
		}
		byExp[r.expiry] = append(byExp[r.expiry], r)
	}
	s.Spot = spot
	s.NContracts = len(rows)
	for _, q := range rows {
		if q.hasBook {
			s.NQuotes++
		}
	}
	if spot <= 0 {
		// Without a spot there is no forward moneyness; the payload carries none.
		// Fall back to the chain's most common strike neighbourhood is NOT tried —
		// a surface without an underlying price is not a surface.
		return s, fmt.Errorf("no underlying price in payload; cannot compute forward moneyness")
	}

	// The vendor's greeks/IV are absent in the replayed path; the chain's own
	// prices are inverted against T, so T must use the CALC DATE (the session),
	// not the window's wall clock if the caller passed a tightened one.
	now := windowEnd
	for _, exp := range sortedKeys(byExp) {
		d, err := time.Parse("2006-01-02", exp)
		if err != nil {
			if cfgDebug {
				fmt.Printf("DBG bad expiry %q\n", exp)
			}
			continue
		}
		T := d.Sub(now).Hours() / 24.0 / 365.0
		if T <= 0 {
			if cfgDebug {
				fmt.Printf("DBG expired %s T=%.5f\n", exp, T)
			}
			continue
		}
		qs := byExp[exp]
		if len(qs) < cfg.MinQuotesTenor {
			if cfgDebug {
				fmt.Printf("DBG few quotes %s n=%d\n", exp, len(qs))
			}
			continue
		}
		fwd := spot // r=0, q=0 for the provisional core: the forward IS the spot
		if qs[0].fwd > 0 {
			fwd = qs[0].fwd
		}
		ks := make([]float64, 0, len(qs))
		ws := make([]float64, 0, len(qs))
		for _, q := range qs {
			mid := 0.5 * (q.bid + q.ask)
			if mid <= 0 {
				continue
			}
			iv := invertBlackIV(mid, fwd, q.strike, T, q.isCall)
			if math.IsNaN(iv) || iv <= 0 || iv > 5 {
				continue
			}
			ks = append(ks, math.Log(q.strike/fwd))
			ws = append(ws, iv*iv*T)
		}
		if cfgDebug {
			fmt.Printf("DBG %s quotes=%d valid_ivs=%d T=%.5f fwd=%.4f\n", exp, len(qs), len(ks), T, fwd)
			if len(ks) > 0 {
				fmt.Printf("DBG   k0=%.4f w0=%.6f iv0=%.4f\n", ks[0], ws[0], math.Sqrt(ws[0]/T))
			} else if len(qs) > 0 {
				for j, q := range qs {
					if j > 2 {
						break
					}
					mid := 0.5 * (q.bid + q.ask)
					fmt.Printf("DBG   q K=%.4f call=%v bid=%.4f ask=%.4f mid=%.4f iv=%v intr=%.4f par=%.4f\n",
						q.strike, q.isCall, q.bid, q.ask, mid,
						invertBlackIV(mid, fwd, q.strike, T, q.isCall),
						math.Max(fwd-q.strike, 0), math.Min(fwd, q.strike))
				}
			}
		}
		if len(ks) < cfg.MinQuotesTenor {
			if cfgDebug {
				fmt.Printf("DBG   -> dropped: fewer than %d valid IVs\n", cfg.MinQuotesTenor)
			}
			continue
		}
		theta, rho, psi, rmse := fitSVI(ks, ws)
		s.Tenors = append(s.Tenors, TenorFit{
			Expiry: exp, T: T, Theta: theta, Rho: rho, Psi: psi,
			Fwd: fwd, N: len(ks), RMSE: rmse,
		})
	}
	if len(s.Tenors) > 0 {
		s.Status = "ok"
	}
	s.FitMS = float64(time.Since(start).Microseconds()) / 1000.0
	s.PublishedNS = time.Now().UnixNano()
	return s, nil
}

// invertBlackIV solves for implied vol given a mid price (bisection; robust, and
// this core is a transport fixture, not a performance path).
func invertBlackIV(price, fwd, strike, T float64, isCall bool) float64 {
	lo, hi := 1e-4, 5.0
	target := price
	f := func(sigma float64) float64 {
		return blackPrice(fwd, strike, T, sigma, isCall)
	}
	// A price below intrinsic has no solution; below minimum value likewise.
	if f(lo) > target {
		return math.NaN()
	}
	if f(hi) < target {
		return math.NaN()
	}
	for i := 0; i < 100; i++ {
		mid := 0.5 * (lo + hi)
		if f(mid) > target {
			hi = mid
		} else {
			lo = mid
		}
	}
	return 0.5 * (lo + hi)
}

func blackPrice(fwd, strike, T, sigma float64, isCall bool) float64 {
	if sigma <= 0 || T <= 0 {
		if isCall {
			return math.Max(fwd-strike, 0)
		}
		return math.Max(strike-fwd, 0)
	}
	sqrtT := math.Sqrt(T)
	d1 := (math.Log(fwd/strike) + 0.5*sigma*sigma*T) / (sigma * sqrtT)
	d2 := d1 - sigma*sqrtT
	if isCall {
		return fwd*normCDF(d1) - strike*normCDF(d2)
	}
	return strike*normCDF(-d2) - fwd*normCDF(-d1)
}

func normCDF(x float64) float64 { return 0.5 * math.Erfc(-x/math.Sqrt2) }

// fitSVI fits w(k) = theta*(1 + rho*k/sqrt(k^2+psi)) by coordinate descent on a
// coarse grid followed by a local refine. Deterministic, no RNG, no external dep.
func fitSVI(ks, ws []float64) (theta, rho, psi, rmse float64) {
	if len(ks) == 0 {
		return math.NaN(), math.NaN(), math.NaN(), math.NaN()
	}
	best := math.Inf(1)
	// ATM total variance: the closest strike to the forward.
	atm := ws[0]
	var bestAbs = math.Inf(1)
	for i := range ks {
		if a := math.Abs(ks[i]); a < bestAbs {
			bestAbs, atm = a, ws[i]
		}
	}
	for _, th := range linspace(atm*0.5, atm*1.5, 11) {
		if th <= 0 {
			continue
		}
		for _, r := range linspace(-0.9, 0.9, 19) {
			for _, p := range linspace(0.01, 1.0, 20) {
				e := sse(ks, ws, th, r, p)
				if e < best {
					best, theta, rho, psi = e, th, r, p
				}
			}
		}
	}
	// local refine
	for iter := 0; iter < 60; iter++ {
		for _, step := range []float64{0.05, 0.01, 0.002} {
			for _, d := range [][3]float64{{step, 0, 0}, {-step, 0, 0}, {0, step, 0}, {0, -step, 0}, {0, 0, step}, {0, 0, -step}} {
				th, r, p := theta+d[0]*theta, rho+d[1], psi+d[2]*psi
				if th <= 0 || p <= 1e-6 || math.Abs(r) >= 0.999 {
					continue
				}
				if e := sse(ks, ws, th, r, p); e < best {
					best, theta, rho, psi = e, th, r, p
				}
			}
		}
	}
	rmse = math.Sqrt(best / float64(len(ks)))
	return
}

func sse(ks, ws []float64, theta, rho, psi float64) float64 {
	var s float64
	for i, k := range ks {
		m := theta * (1 + rho*k/math.Sqrt(k*k+psi))
		d := ws[i] - m
		s += d * d
	}
	return s
}

func linspace(a, b float64, n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = a + (b-a)*float64(i)/float64(n-1)
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

// ---- the consumer ----------------------------------------------------------

type consumerConfig struct {
	AMQPURL    string
	Exchange   string
	Queue      string
	Binding    string
	DLX        string
	DLQ        string
	Output     string // exchange surfaces are published to
	HealthAddr string
	Configs    []Config
}

type Service struct {
	cfg  consumerConfig
	log  *slog.Logger
	mu   sync.Mutex
	pub  *amqp.Channel
	conn *amqp.Connection

	consumed, published, failed int64
}

func NewService(cfg consumerConfig, log *slog.Logger) *Service { return &Service{cfg: cfg, log: log} }

// Run consumes, calibrates and publishes until ctx is done.
func (s *Service) Run(ctx context.Context) error { return s.RunWithOutput(ctx, "") }

// RunWithOutput is Run with the surface exchange named explicitly.
func (s *Service) RunWithOutput(ctx context.Context, output string) error {
	s.cfg.Output = output
	return s.run(ctx)
}

func (s *Service) run(ctx context.Context) error {
	for {
		if err := s.session(ctx); ctx.Err() != nil {
			return ctx.Err()
		} else if err != nil {
			s.log.Warn("session ended", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Service) session(ctx context.Context) error {
	conn, err := amqp.Dial(s.cfg.AMQPURL)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := ch.ExchangeDeclare(s.cfg.Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(s.output(), "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(s.cfg.DLX, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(s.cfg.DLQ, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(s.cfg.DLQ, "", s.cfg.DLX, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(s.cfg.Queue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange": s.cfg.DLX,
	}); err != nil {
		return err
	}
	if err := ch.QueueBind(s.cfg.Queue, s.cfg.Binding, s.cfg.Exchange, false, nil); err != nil {
		return err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	s.log.Info("consuming", "queue", s.cfg.Queue, "binding", s.cfg.Binding)
	dels, err := ch.Consume(s.cfg.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-dels:
			if !ok {
				return fmt.Errorf("delivery channel closed")
			}
			if err := s.handle(ctx, ch, d); err != nil {
				s.log.Error("calibrate+inject failed", "err", err)
				s.incFailed()
				_ = d.Nack(false, false)
				continue
			}
			_ = d.Ack(false)
			s.incConsumed()
		}
	}
}

func (s *Service) handle(ctx context.Context, ch *amqp.Channel, d amqp.Delivery) error {
	underlying, _ := d.Headers["underlying"].(string)
	if underlying == "" {
		return fmt.Errorf("missing underlying header")
	}
	rows, snap, err := DecodeChainIPC(d.Body)
	if err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	cfg, ok := s.configFor(underlying)
	if !ok {
		return fmt.Errorf("no calibration config for %s", underlying)
	}
	windowEnd := time.Unix(0, snap)
	if iv, ok := d.Headers["snapshot_ts_ns"].(int64); ok && iv > 0 {
		windowEnd = time.Unix(0, iv)
	}
	surface, err := Fit(rows, cfg, windowEnd)
	if err != nil {
		return err
	}
	surface.WindowEndNS = windowEnd.UnixNano()
	surface.PublishedNS = time.Now().UnixNano()

	body, err := json.Marshal(surface)
	if err != nil {
		return err
	}
	// The SAME calibration_id rides in the header and in the JSON body, and it is
	// the id the R2 row for this surface is written under.
	routing := "surfaces." + cfg.SurfaceID() + "." + underlying
	err = ch.PublishWithContext(ctx, s.output(), routing, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    surface.CalibrationID + "-" + underlying + "-" + fmt.Sprint(windowEnd.UnixNano()),
		Type:         "iv_surface",
		Headers: amqp.Table{
			"calibration_id":  surface.CalibrationID,
			"underlying":      underlying,
			"window_start_ns": surface.WindowStartNS,
			"window_end_ns":   surface.WindowEndNS,
			"status":          surface.Status,
			"n_tenors":        len(surface.Tenors),
		},
		Body: body,
	})
	if err != nil {
		return err
	}
	s.log.Info("surface published",
		"calibration_id", surface.CalibrationID, "underlying", underlying,
		"tenors", len(surface.Tenors), "status", surface.Status, "routing_key", routing)
	s.incPublished()
	return nil
}

func (s *Service) output() string {
	if s.cfg.Output != "" {
		return s.cfg.Output
	}
	return s.cfg.Exchange
}

func (s *Service) configFor(underlying string) (Config, bool) {
	for _, c := range s.cfg.Configs {
		if c.Underlying == underlying {
			return c, true
		}
	}
	return Config{}, false
}

func (s *Service) incConsumed()  { s.mu.Lock(); s.consumed++; s.mu.Unlock() }
func (s *Service) incPublished() { s.mu.Lock(); s.published++; s.mu.Unlock() }
func (s *Service) incFailed()    { s.mu.Lock(); s.failed++; s.mu.Unlock() }

// Health serves /healthz with counters.
func (s *Service) Health(addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "consumed": s.consumed, "published": s.published, "failed": s.failed,
		})
	})
	_ = http.ListenAndServe(addr, mux)
}
