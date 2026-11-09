package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// snapshotColumns is the recorder's table contract. Order matters: INSERTs name
// these columns explicitly, so adding a column at the end is backward compatible.
var snapshotColumns = []string{
	"underlying", "symbol", "snapshot_ts", "quote_ts", "trade_ts",
	"bid_price", "bid_size", "bid_exchange_id",
	"ask_price", "ask_size", "ask_exchange_id",
	"mid_price", "last_trade_price", "last_trade_size",
	"implied_volatility", "delta", "gamma", "theta", "vega", "rho",
	"open_interest", "break_even_price", "underlying_price",
	"expiration_date", "strike_price", "contract_type", "multiplier",
}

const snapshotDDL = `(
  underlying varchar NOT NULL,
  symbol varchar NOT NULL,
  snapshot_ts timestamp(9) NOT NULL,
  quote_ts timestamp(9),
  trade_ts timestamp(9),
  bid_price integer,
  bid_size integer,
  bid_exchange_id integer,
  ask_price integer,
  ask_size integer,
  ask_exchange_id integer,
  mid_price integer,
  last_trade_price integer,
  last_trade_size integer,
  implied_volatility double,
  delta double,
  gamma double,
  theta double,
  vega double,
  rho double,
  open_interest bigint,
  break_even_price integer,
  underlying_price integer,
  expiration_date date,
  strike_price integer,
  contract_type varchar,
  multiplier integer
)
WITH (
  format = 'PARQUET',
  partitioning = ARRAY['day(snapshot_ts)']
)`

var qualifiedTable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$`)

// Snapshot is one SQL-ready chain row. Prices are already basis points, so the
// same struct can be built from vendor dollars or decoded from Arrow without a
// dollars -> bp -> dollars round trip.
type Snapshot struct {
	Symbol          string
	QuoteTS         *int64
	TradeTS         *int64
	BidPrice        *int32
	BidSize         *int32
	BidExchange     *int32
	AskPrice        *int32
	AskSize         *int32
	AskExchange     *int32
	Midpoint        *int32
	LastTradePrice  *int32
	LastTradeSize   *int32
	IV              *float64
	Delta           *float64
	Gamma           *float64
	Theta           *float64
	Vega            *float64
	Rho             *float64
	OpenInterest    *int64
	BreakEven       *int32
	UnderlyingPrice *int32
	ExpirationDate  string
	StrikePrice     *int32
	ContractType    string
	Multiplier      *int32
}

func chainToSnapshot(rows []ChainRow) []Snapshot {
	out := make([]Snapshot, len(rows))
	for i, r := range rows {
		out[i] = Snapshot{
			Symbol: r.Symbol, QuoteTS: r.QuoteTS, TradeTS: r.TradeTS,
			BidPrice: bp(r.BidPrice), BidSize: r.BidSize, BidExchange: r.BidExchange,
			AskPrice: bp(r.AskPrice), AskSize: r.AskSize, AskExchange: r.AskExchange,
			Midpoint: bp(r.Midpoint), LastTradePrice: bp(r.LastTradePrice), LastTradeSize: r.LastTradeSize,
			IV: r.IV, Delta: r.Delta, Gamma: r.Gamma, Theta: r.Theta, Vega: r.Vega, Rho: r.Rho,
			OpenInterest: r.OpenInterest, BreakEven: bp(r.BreakEven),
			UnderlyingPrice: bp(r.UnderlyingPrice), ExpirationDate: r.ExpirationDate,
			StrikePrice: bp(r.StrikePrice), ContractType: r.ContractType, Multiplier: r.Multiplier,
		}
	}
	return out
}

type TrinoSink struct {
	url     string
	catalog string
	schema  string
	http    *http.Client
}

func NewTrinoSink(url, catalog, schema string) *TrinoSink {
	return &TrinoSink{
		url:     strings.TrimRight(url, "/"),
		catalog: catalog,
		schema:  schema,
		http:    &http.Client{Timeout: 300 * time.Second},
	}
}

func (s *TrinoSink) EnsureTable(ctx context.Context, table string) error {
	if !qualifiedTable.MatchString(table) {
		return fmt.Errorf("invalid table %q (want catalog.schema.table)", table)
	}
	if _, err := s.exec(ctx, "CREATE TABLE IF NOT EXISTS "+table+" "+snapshotDDL); err != nil {
		return fmt.Errorf("create %s: %w", table, err)
	}
	return nil
}

func (s *TrinoSink) Insert(ctx context.Context, table, underlying string, snapshotNS int64, rows []Snapshot) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if !qualifiedTable.MatchString(table) {
		return 0, fmt.Errorf("invalid table %q", table)
	}
	// One statement is atomic in Iceberg. Keep the chunk large enough that a
	// 1,100-contract chain is one INSERT (~230 KB of SQL), well under Trino's
	// 1 MB query-length default.
	const chunk = 2000
	inserted := 0
	for start := 0; start < len(rows); start += chunk {
		end := start + chunk
		if end > len(rows) {
			end = len(rows)
		}
		sql := buildInsert(table, underlying, snapshotNS, rows[start:end])
		if _, err := s.exec(ctx, sql); err != nil {
			return inserted, fmt.Errorf("insert rows %d..%d: %w", start, end, err)
		}
		inserted += end - start
	}
	return inserted, nil
}

func buildInsert(table, underlying string, snapshotNS int64, rows []Snapshot) string {
	var b strings.Builder
	b.Grow(len(rows) * 220)
	b.WriteString("INSERT INTO ")
	b.WriteString(table)
	b.WriteString(" (")
	b.WriteString(strings.Join(snapshotColumns, ", "))
	b.WriteString(") VALUES ")

	ts := sqlTimestamp(snapshotNS)
	for i, r := range rows {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('(')
		b.WriteString(sqlString(underlying))
		b.WriteByte(',')
		b.WriteString(sqlString(r.Symbol))
		b.WriteByte(',')
		b.WriteString(ts)
		b.WriteByte(',')
		b.WriteString(sqlTS(r.QuoteTS))
		b.WriteByte(',')
		b.WriteString(sqlTS(r.TradeTS))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.BidPrice))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.BidSize))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.BidExchange))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.AskPrice))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.AskSize))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.AskExchange))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.Midpoint))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.LastTradePrice))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.LastTradeSize))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.IV))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.Delta))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.Gamma))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.Theta))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.Vega))
		b.WriteByte(',')
		b.WriteString(sqlF64(r.Rho))
		b.WriteByte(',')
		b.WriteString(sqlI64(r.OpenInterest))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.BreakEven))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.UnderlyingPrice))
		b.WriteByte(',')
		b.WriteString(sqlDate(r.ExpirationDate))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.StrikePrice))
		b.WriteByte(',')
		b.WriteString(sqlStringOrNull(r.ContractType))
		b.WriteByte(',')
		b.WriteString(sqlI32(r.Multiplier))
		b.WriteByte(')')
	}
	return b.String()
}

func sqlString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlStringOrNull(s string) string {
	if s == "" {
		return "NULL"
	}
	return sqlString(s)
}

func sqlTimestamp(ns int64) string {
	return "TIMESTAMP '" + time.Unix(0, ns).UTC().Format("2006-01-02 15:04:05.000000000") + "'"
}

func sqlTS(ns *int64) string {
	if ns == nil || *ns == 0 {
		return "NULL"
	}
	return sqlTimestamp(*ns)
}

func sqlDate(ymd string) string {
	if ymd == "" {
		return "NULL"
	}
	t, err := time.Parse("2006-01-02", ymd)
	if err != nil {
		return "NULL"
	}
	return "DATE '" + t.Format("2006-01-02") + "'"
}

func sqlI32(v *int32) string {
	if v == nil {
		return "NULL"
	}
	return strconv.FormatInt(int64(*v), 10)
}

func sqlI64(v *int64) string {
	if v == nil {
		return "NULL"
	}
	return strconv.FormatInt(*v, 10)
}

func sqlF64(v *float64) string {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return "NULL"
	}
	return strconv.FormatFloat(*v, 'g', -1, 64)
}

type trinoError struct {
	Message string `json:"message"`
}

type trinoResponse struct {
	ID      string          `json:"id"`
	NextURI string          `json:"nextUri"`
	Error   *trinoError     `json:"error"`
	Stats   json.RawMessage `json:"stats"`
}

// exec runs one statement and drains the protocol's nextUri chain. Trino's HTTP
// protocol has no prepared statements; literals are the interface.
func (s *TrinoSink) exec(ctx context.Context, sql string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/v1/statement", bytes.NewReader([]byte(sql)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Trino-User", "fino-recorder")
	if s.catalog != "" {
		req.Header.Set("X-Trino-Catalog", s.catalog)
	}
	if s.schema != "" {
		req.Header.Set("X-Trino-Schema", s.schema)
	}

	resp, err := s.http.Do(req)
	if err != nil {
		return 0, err
	}
	var rows int64
	for {
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return rows, readErr
		}
		if resp.StatusCode != http.StatusOK {
			return rows, fmt.Errorf("trino HTTP %d: %s", resp.StatusCode, snippet(body))
		}
		var tr trinoResponse
		if err := json.Unmarshal(body, &tr); err != nil {
			return rows, fmt.Errorf("decode trino response: %w", err)
		}
		if tr.Error != nil {
			return rows, fmt.Errorf("trino: %s", tr.Error.Message)
		}
		if tr.NextURI == "" {
			return rows, nil
		}
		req, err = http.NewRequestWithContext(ctx, http.MethodGet, tr.NextURI, nil)
		if err != nil {
			return rows, err
		}
		req.Header.Set("X-Trino-User", "fino-recorder")
		resp, err = s.http.Do(req)
		if err != nil {
			return rows, err
		}
	}
}
