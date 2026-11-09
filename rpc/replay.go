package main

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ReplaySource rebuilds a chain snapshot for a HISTORICAL window from the ticks
// already in the warehouse. The vendor REST API only serves the current chain,
// so a windowed replay cannot come from it.
//
// A contract is in the window's chain when it has at least one usable quote in
// [start, end): bid and ask both present and positive, ask >= bid. The row
// carries that window's LAST quote per contract (the state at window close, which
// is what a snapshot means) and the window's last trade per contract. Greeks and
// IV are absent by construction: the vendor computes them, and recomputing them
// here would make the test assert its own maths.
type ReplaySource struct {
	trino   *TrinoSink
	market  string // catalog.schema holding the tick tables
	pageMax int
}

func NewReplaySource(trino *TrinoSink, market string) *ReplaySource {
	return &ReplaySource{trino: trino, market: market, pageMax: 5000}
}

func (r *ReplaySource) table(name string) string {
	return r.market + "." + name
}

// dayBounds returns the UTC day containing the window, for a cheap partition prune.
func dayBounds(startNS, endNS int64) (string, string) {
	lo := time.Unix(0, startNS).UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	hi := time.Unix(0, endNS).UTC().Truncate(24 * time.Hour).Add(48 * time.Hour)
	const layout = "2006-01-02 15:04:05"
	return lo.Format(layout), hi.Format(layout)
}

type replayQuote struct {
	symbol   string
	ts       int64
	bid, ask *int32
	bidSize  *int32
	askSize  *int32
	bidExch  *int32
	askExch  *int32
	seq      *int64
}

type replayTrade struct {
	symbol string
	ts     int64
	px     *int32
	size   *int32
	exch   *int32
}

// Chain returns the window's synthetic chain in the same row shape the vendor
// path produces, so the Arrow builder and every consumer are unchanged.
func (r *ReplaySource) Chain(ctx context.Context, underlying string, startNS, endNS int64) ([]ChainRow, error) {
	// seq is selected for deterministic "last row" ordering inside SQL, not read here.
	_ = dayBounds
	sql := fmt.Sprintf(`
WITH q AS (
  -- Whole-dollar venues quote in cents: the tick table stores price*10000, so a
  -- 207.50 bid arrives as 2075000. The replay returns DOLLARS like the vendor.
  SELECT symbol, sip_timestamp, cast(bid_price / 10000.0 AS double) AS bid_price,
         bid_size, bid_exchange_id,
         cast(ask_price / 10000.0 AS double) AS ask_price, ask_size, ask_exchange_id,
         sequence_number,
         row_number() OVER (PARTITION BY symbol ORDER BY sip_timestamp DESC, sequence_number DESC) AS rn
    FROM %s
   WHERE sip_timestamp >= TIMESTAMP '%s'
     AND sip_timestamp <  TIMESTAMP '%s'
     AND symbol LIKE 'O:${U}%%'
     AND bid_price IS NOT NULL AND ask_price IS NOT NULL
     AND bid_price > 0 AND ask_price > 0 AND ask_price >= bid_price
),
t AS (
  SELECT symbol, sip_timestamp, cast(price / 10000.0 AS double) AS price, size, exchange_id,
         row_number() OVER (PARTITION BY symbol ORDER BY sip_timestamp DESC, sequence_number DESC) AS rn
    FROM %s
   WHERE sip_timestamp >= TIMESTAMP '%s'
     AND sip_timestamp <  TIMESTAMP '%s'
     AND symbol LIKE 'O:${U}%%'
),
last_q AS (SELECT * FROM q WHERE rn = 1),
last_t AS (SELECT * FROM t WHERE rn = 1)
SELECT a.symbol, a.sip_timestamp, a.bid_price, a.bid_size, a.bid_exchange_id,
       a.ask_price, a.ask_size, a.ask_exchange_id, a.sequence_number,
       b.sip_timestamp, b.price, b.size, b.exchange_id
  FROM last_q a LEFT JOIN last_t b ON a.symbol = b.symbol
`,
		r.table("option_quote_tick"), tsLiteral(startNS), tsLiteral(endNS),
		r.table("option_trade_tick"), tsLiteral(startNS), tsLiteral(endNS))

	// Trino has no bound parameters over the HTTP protocol; the only interpolated
	// value is the underlying, and it is validated to an identifier charset.
	u := strings.ToUpper(strings.TrimSpace(underlying))
	if !underlyingRe.MatchString(u) {
		return nil, fmt.Errorf("invalid underlying %q", underlying)
	}
	sql = strings.ReplaceAll(sql, "${U}", u)

	rows, err := r.trino.TrinoQuery(ctx, sql)
	if err != nil {
		return nil, err
	}

	out := make([]ChainRow, 0, len(rows))
	for _, row := range rows {
		sym := strOf(row[0])
		if sym == "" {
			continue
		}
		out = append(out, ChainRow{
			Symbol:         sym,
			QuoteTS:        i64FromTS(row[1]),
			BidPrice:       f64Of(row[2]),
			BidSize:        i32Of(row[3]),
			BidExchange:    i32Of(row[4]),
			AskPrice:       f64Of(row[5]),
			AskSize:        i32Of(row[6]),
			AskExchange:    i32Of(row[7]),
			TradeTS:        i64FromTS(row[9]),
			LastTradePrice: f64Of(row[10]),
			LastTradeSize:  i32Of(row[11]),
			ExpirationDate: expiryFromOSI(sym),
			StrikePrice:    strikeFromOSI(sym),
			ContractType:   rightFromOSI(sym),
			Multiplier:     int32Val(1),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out, nil
}

// ---- OSI symbol parsing ----------------------------------------------------

var osiRe = regexp.MustCompile(`^O:([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$`)

var underlyingRe = regexp.MustCompile(`^[A-Z][A-Z0-9.]{0,9}$`)

func expiryFromOSI(sym string) string {
	m := osiRe.FindStringSubmatch(sym)
	if m == nil {
		return ""
	}
	yy, _ := strconv.Atoi(m[2])
	mm, _ := strconv.Atoi(m[3])
	dd, _ := strconv.Atoi(m[4])
	return fmt.Sprintf("20%02d-%02d-%02d", yy, mm, dd)
}

func rightFromOSI(sym string) string {
	m := osiRe.FindStringSubmatch(sym)
	if m == nil {
		return ""
	}
	if m[5] == "C" {
		return "call"
	}
	return "put"
}

func strikeFromOSI(sym string) *float64 {
	m := osiRe.FindStringSubmatch(sym)
	if m == nil {
		return nil
	}
	raw, err := strconv.Atoi(m[6])
	if err != nil {
		return nil
	}
	v := float64(raw) / 1000.0
	return &v
}

// ---- small no-value helpers -------------------------------------------------

func tsLiteral(ns int64) string {
	return time.Unix(0, ns).UTC().Format("2006-01-02 15:04:05.000000000")
}

func int32Val(v int32) *int32 { return &v }

func i64FromTS(v *string) *int64 {
	if v == nil || *v == "" {
		return nil
	}
	n := tsFromString(v)
	if n == 0 {
		return nil
	}
	return &n
}

// Expiry/right/strike parsing for OSI tickers; see the strings above.
func _unused() {}

// UnderlyingPrice is the last equity trade print in the window: the spot every
// replay row carries, because the vendor snapshot's underlying_asset is not in
// the warehouse.
func (r *ReplaySource) UnderlyingPrice(ctx context.Context, underlying string, startNS, endNS int64) (float64, error) {
	_ = endNS // the price is the last print at or before the window end
	u := strings.ToUpper(strings.TrimSpace(underlying))
	if !underlyingRe.MatchString(u) {
		return 0, fmt.Errorf("invalid underlying %q", underlying)
	}
	// Last print at or before the window end: the spot is the forward anchor.
	// Window end, not window start: PLTR's option tape can begin later than the
	// requested window (measured 2026-10-30), and the spot at the end is the
	// forward anchor the quotes are compared against.
	sql := fmt.Sprintf(`SELECT cast(price / 10000.0 AS varchar) FROM %s
	  WHERE symbol = '%s'
	    AND sip_timestamp <  TIMESTAMP '%s'
	  ORDER BY sip_timestamp DESC, sequence_number DESC LIMIT 1`,
		r.table("equity_trade_tick"), u, tsLiteral(endNS))
	rows, err := r.trino.TrinoQuery(ctx, sql)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 || len(rows[0]) == 0 || rows[0][0] == nil {
		return 0, fmt.Errorf("no equity print for %s in window", u)
	}
	px := f64Of(rows[0][0])
	if px == nil {
		return 0, fmt.Errorf("unparseable price %q", *rows[0][0])
	}
	return *px, nil
}
