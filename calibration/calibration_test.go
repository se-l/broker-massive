package calibration

import (
	"math"
	"testing"
	"time"
)

func TestSurfaceIDIsStableAndFieldSensitive(t *testing.T) {
	base := Config{
		Name: "a", Underlying: "PLTR", WindowMinutes: 10,
		FitVersion: "v1", MinMoneyness: -0.5, MaxMoneyness: 0.5, MinQuotesTenor: 3,
	}
	id := base.SurfaceID()
	if len(id) != 4+12 || id[:4] != "ivs_" {
		t.Fatalf("surface id shape: %q", id)
	}
	renamed := base
	renamed.Name = "b"
	if renamed.SurfaceID() != id {
		t.Fatal("renaming a config must not fork its id")
	}
	retuned := base
	retuned.WindowMinutes = 5
	if retuned.SurfaceID() == id {
		t.Fatal("a behavioural change must produce a new id")
	}
}

func TestFitRecoversSyntheticSurface(t *testing.T) {
	// Build a chain from a known SVI surface on a 10 % moneyness band, then check
	// the fit returns the same family and a sane IV band.
	spot := 188.0
	exp := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	now := time.Date(2026, 10, 30, 14, 10, 0, 0, time.UTC)
	T := exp.Sub(now).Hours() / 24 / 365

	want := TenorFit{Theta: 0.09, Rho: -0.4, Psi: 0.2}
	var rows []row
	for i := -20; i <= 20; i++ {
		k := float64(i) * 0.005
		strike := spot * math.Exp(k)
		w := want.Theta * (1 + want.Rho*k/math.Sqrt(k*k+want.Psi))
		iv := math.Sqrt(w / T)
		price := blackPrice(spot, strike, T, iv, true)
		rows = append(rows, row{
			symbol: "X", expiry: exp.Format("2006-01-02"), strike: strike, isCall: true,
			bid: price * 0.999, ask: price * 1.001, spot: spot, hasBook: true,
		})
	}
	cfg := Config{Name: "t", Underlying: "PLTR", WindowMinutes: 10, FitVersion: "v",
		MinMoneyness: -0.5, MaxMoneyness: 0.5, MinQuotesTenor: 3}
	s, err := Fit(rows, cfg, now)
	if err != nil {
		t.Fatalf("fit: %v", err)
	}
	if len(s.Tenors) != 1 || s.Status != "ok" {
		t.Fatalf("expected one tenor, got %d status=%s", len(s.Tenors), s.Status)
	}
	got := s.Tenors[0]
	if math.Abs(got.Rho-want.Rho) > 0.35 {
		t.Errorf("rho %.3f vs %.3f", got.Rho, want.Rho)
	}
	if math.Abs(got.Theta-want.Theta) > 0.05 {
		t.Errorf("theta %.4f vs %.4f", got.Theta, want.Theta)
	}
}
