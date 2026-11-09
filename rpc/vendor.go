package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	vendorapi "github.com/massive-com/client-go/v3/rest/gen"
)

const (
	defaultBaseURL   = "https://api.massive.com"
	defaultPageLimit = 50000
	maxPages         = 100000
)

// Vendor is the REST side of the service. It deliberately does not use
// rest.Client: that type hard-codes a 60s timeout, has no retries, and its
// iterator re-marshals every row into map[string]any. We keep the generated
// request builders (URL/params/auth surface) and own the transport.
type Vendor struct {
	http *http.Client
	key  string
	base string
}

func NewVendor(key, base string) *Vendor {
	if base == "" {
		base = defaultBaseURL
	}
	return &Vendor{
		http: &http.Client{Timeout: 120 * time.Second},
		key:  key,
		base: strings.TrimRight(base, "/"),
	}
}

func (v *Vendor) do(ctx context.Context, req *http.Request) ([]byte, error) {
	req = req.WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+v.key)
	req.Header.Set("Accept", "application/json")

	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		if attempt > 0 {
			delay := time.Duration(1<<uint(attempt-1)) * time.Second
			if delay > 30*time.Second {
				delay = 30 * time.Second
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}

		resp, err := v.http.Do(req.Clone(ctx))
		if err != nil {
			lastErr = err
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		switch {
		case resp.StatusCode == http.StatusOK:
			return body, nil
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			lastErr = fmt.Errorf("vendor HTTP %d: %s", resp.StatusCode, snippet(body))
			continue
		default:
			return nil, fmt.Errorf("vendor HTTP %d: %s", resp.StatusCode, snippet(body))
		}
	}
	return nil, fmt.Errorf("vendor request failed after retries: %w", lastErr)
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// eachPage walks the vendor's cursor chain. It hands back the raw results array
// of every page and returns the number of pages read.
func (v *Vendor) eachPage(ctx context.Context, first *http.Request, fn func(json.RawMessage) error) (int, error) {
	req := first
	pages := 0
	for req != nil {
		pages++
		if pages > maxPages {
			return pages, errors.New("page cap exceeded")
		}
		body, err := v.do(ctx, req)
		if err != nil {
			return pages, err
		}
		var env struct {
			Results json.RawMessage `json:"results"`
			NextURL string          `json:"next_url"`
			Status  string          `json:"status"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return pages, fmt.Errorf("decode page: %w", err)
		}
		if len(env.Results) > 0 && string(env.Results) != "null" {
			if err := fn(env.Results); err != nil {
				return pages, err
			}
		}
		if env.NextURL == "" {
			break
		}
		req, err = http.NewRequestWithContext(ctx, http.MethodGet, env.NextURL, nil)
		if err != nil {
			return pages, err
		}
	}
	return pages, nil
}

func (v *Vendor) nextURL(ctx context.Context, raw string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	return req, nil
}

func intPtr[T any](v T) *T { return &v }

func bp(price *float64) *int32 {
	if price == nil {
		return nil
	}
	v := int32(math.Round(*price * 10000))
	return &v
}

func bpValue(price float64) int32 { return int32(math.Round(price * 10000)) }

func i32Ptr(p *int64) *int32 {
	if p == nil {
		return nil
	}
	v := int32(*p)
	return &v
}

// parseInt64 parses the vendor's string trade ids.
func parseInt64(s *string) *int64 {
	if s == nil || *s == "" {
		return nil
	}
	v, err := strconv.ParseInt(*s, 10, 64)
	if err != nil {
		return nil
	}
	return &v
}

// ---- rows -----------------------------------------------------------------

type OptionQuoteRow struct {
	SipTimestamp   int64    `json:"sip_timestamp"`
	SequenceNumber *int64   `json:"sequence_number"`
	BidPrice       *float64 `json:"bid_price"`
	BidSize        *int32   `json:"bid_size"`
	BidExchange    *int32   `json:"bid_exchange"`
	AskPrice       *float64 `json:"ask_price"`
	AskSize        *int32   `json:"ask_size"`
	AskExchange    *int32   `json:"ask_exchange"`
}

type EquityQuoteRow struct {
	SipTimestamp   int64    `json:"sip_timestamp"`
	ParticipantTS  *int64   `json:"participant_timestamp"`
	SequenceNumber *int32   `json:"sequence_number"`
	BidPrice       *float64 `json:"bid_price"`
	BidSize        *int32   `json:"bid_size"`
	BidExchange    *int32   `json:"bid_exchange"`
	AskPrice       *float64 `json:"ask_price"`
	AskSize        *int32   `json:"ask_size"`
	AskExchange    *int32   `json:"ask_exchange"`
	Conditions     []int32  `json:"conditions"`
	Tape           *int32   `json:"tape"`
}

type OptionTradeRow struct {
	SipTimestamp   int64    `json:"sip_timestamp"`
	SequenceNumber *int64   `json:"sequence_number"`
	Price          *float64 `json:"price"`
	Size           *int32   `json:"size"`
	Exchange       *int32   `json:"exchange"`
	Conditions     []int32  `json:"conditions"`
	Correction     *int32   `json:"correction"`
}

type EquityTradeRow struct {
	SipTimestamp  int64    `json:"sip_timestamp"`
	ParticipantTS *int64   `json:"participant_timestamp"`
	SequenceNum   *int32   `json:"sequence_number"`
	Price         *float64 `json:"price"`
	Size          *int32   `json:"size"`
	Exchange      *int32   `json:"exchange"`
	ID            *string  `json:"id"`
	Conditions    []int32  `json:"conditions"`
	Tape          *int32   `json:"tape"`
}

// ---- fetch ----------------------------------------------------------------

// FirstRequest builds the first vendor page for a Fetch call using the
// generated request builders (URL, parameter names and enums stay in sync with
// the vendor spec without adopting rest.Client's timeout/iterator behaviour).
func (v *Vendor) FirstRequest(ctx context.Context, dataset, symbol string, startNS, endNS int64, limit int, desc bool) (*http.Request, error) {
	// Small pages are a trap: the vendor bills per request and a limit of 1
	// turns a 50k-row window into 50k round trips.
	if limit < 1000 || limit > defaultPageLimit {
		limit = defaultPageLimit
	}
	tsGte := strconv.FormatInt(startNS, 10)
	tsLte := strconv.FormatInt(endNS, 10)
	switch dataset {
	case "option_quote":
		order := vendorapi.GetOptionsQuotesParamsOrderAsc
		if desc {
			order = vendorapi.GetOptionsQuotesParamsOrderDesc
		}
		return vendorapi.NewGetOptionsQuotesRequest(v.base, symbol, &vendorapi.GetOptionsQuotesParams{
			TimestampGte: &tsGte, TimestampLte: &tsLte, Limit: &limit, Order: &order,
		})
	case "option_trade":
		order := vendorapi.GetOptionsTradesParamsOrderAsc
		if desc {
			order = vendorapi.GetOptionsTradesParamsOrderDesc
		}
		return vendorapi.NewGetOptionsTradesRequest(v.base, symbol, &vendorapi.GetOptionsTradesParams{
			TimestampGte: &tsGte, TimestampLte: &tsLte, Limit: &limit, Order: &order,
		})
	case "equity_quote":
		order := vendorapi.GetStocksQuotesParamsOrderAsc
		if desc {
			order = vendorapi.GetStocksQuotesParamsOrderDesc
		}
		return vendorapi.NewGetStocksQuotesRequest(v.base, symbol, &vendorapi.GetStocksQuotesParams{
			TimestampGte: &tsGte, TimestampLte: &tsLte, Limit: &limit, Order: &order,
		})
	case "equity_trade":
		order := vendorapi.GetStocksTradesParamsOrderAsc
		if desc {
			order = vendorapi.GetStocksTradesParamsOrderDesc
		}
		return vendorapi.NewGetStocksTradesRequest(v.base, symbol, &vendorapi.GetStocksTradesParams{
			TimestampGte: &tsGte, TimestampLte: &tsLte, Limit: &limit, Order: &order,
		})
	default:
		return nil, fmt.Errorf("unknown dataset %q", dataset)
	}
}

// ChainRows is the convenience form of Chain: every page accumulated.
func (v *Vendor) ChainRows(ctx context.Context, underlying string) ([]ChainRow, error) {
	var rows []ChainRow
	_, err := v.Chain(ctx, underlying, 250, func(page []ChainRow) error {
		rows = append(rows, page...)
		return nil
	})
	return rows, err
}

// ---- contracts and chain ---------------------------------------------------

type OptionContractRow struct {
	Ticker            string  `json:"ticker"`
	Underlying        string  `json:"underlying_ticker"`
	ExpirationDate    string  `json:"expiration_date"`
	StrikePrice       float64 `json:"strike_price"`
	ContractType      string  `json:"contract_type"`
	SharesPerContract *int32  `json:"shares_per_contract"`
	ExerciseStyle     *string `json:"exercise_style"`
}

func (v *Vendor) Contracts(ctx context.Context, underlying, asOf, expiryFrom, expiryTo string, limit int, emit func([]OptionContractRow) error) (int, error) {
	if limit < 500 || limit > 1000 {
		limit = 1000
	}
	params := &vendorapi.ListOptionsContractsParams{
		UnderlyingTicker: intPtr(underlying),
		Limit:            intPtr(limit),
		Order:            orderPtr(vendorapi.ListOptionsContractsParamsOrderAsc),
	}
	if asOf != "" {
		params.AsOf = intPtr(asOf)
	}
	if expiryFrom != "" {
		params.ExpirationDateGte = intPtr(expiryFrom)
	}
	if expiryTo != "" {
		params.ExpirationDateLte = intPtr(expiryTo)
	}
	req, err := vendorapi.NewListOptionsContractsRequest(v.base, params)
	if err != nil {
		return 0, err
	}
	return v.eachPage(ctx, req, func(raw json.RawMessage) error {
		var rows []OptionContractRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return err
		}
		return emit(rows)
	})
}

func orderPtr[T any](v T) *T { return &v }

// ChainRow is one flattened contract from /v3/snapshot/options/{underlying}.
// The nested vendor object is flattened here, once, so every consumer sees the
// same columns.
type ChainRow struct {
	Symbol           string
	QuoteTS          *int64
	TradeTS          *int64
	BidPrice         *float64
	BidSize          *int32
	BidExchange      *int32
	AskPrice         *float64
	AskSize          *int32
	AskExchange      *int32
	Midpoint         *float64
	LastTradePrice   *float64
	LastTradeSize    *int32
	IV               *float64
	Delta            *float64
	Gamma            *float64
	Theta            *float64
	Vega             *float64
	Rho              *float64
	OpenInterest     *int64
	BreakEven        *float64
	UnderlyingPrice  *float64
	UnderlyingTicker string
	UnderlyingTS     *int64
	ExpirationDate   string
	StrikePrice      *float64
	ContractType     string
	Multiplier       *int32
}

type chainResult struct {
	Ticker string `json:"ticker"`
	Detail struct {
		Ticker            string   `json:"ticker"`
		ContractType      string   `json:"contract_type"`
		ExerciseStyle     string   `json:"exercise_style"`
		ExpirationDate    string   `json:"expiration_date"`
		SharesPerContract *int32   `json:"shares_per_contract"`
		StrikePrice       *float64 `json:"strike_price"`
	} `json:"details"`
	LastQuote *struct {
		Ask         *float64 `json:"ask"`
		AskSize     *int32   `json:"ask_size"`
		AskExchange *int32   `json:"ask_exchange"`
		Bid         *float64 `json:"bid"`
		BidSize     *int32   `json:"bid_size"`
		BidExchange *int32   `json:"bid_exchange"`
		LastUpdated *int64   `json:"last_updated"`
		Midpoint    *float64 `json:"midpoint"`
	} `json:"last_quote"`
	LastTrade *struct {
		SipTimestamp *int64   `json:"sip_timestamp"`
		Price        *float64 `json:"price"`
		Size         *int32   `json:"size"`
		Exchange     *int32   `json:"exchange"`
	} `json:"last_trade"`
	Greeks *struct {
		Delta *float64 `json:"delta"`
		Gamma *float64 `json:"gamma"`
		Theta *float64 `json:"theta"`
		Vega  *float64 `json:"vega"`
		Rho   *float64 `json:"rho"`
	} `json:"greeks"`
	ImpliedVolatility *float64 `json:"implied_volatility"`
	OpenInterest      *int64   `json:"open_interest"`
	BreakEvenPrice    *float64 `json:"break_even_price"`
	UnderlyingAsset   *struct {
		Price       *float64 `json:"price"`
		Ticker      string   `json:"ticker"`
		LastUpdated *int64   `json:"last_updated"`
	} `json:"underlying_asset"`
}

func (v *Vendor) Chain(ctx context.Context, underlying string, limit int, emit func([]ChainRow) error) (int, error) {
	// Always page at the ceiling: a small limit means one request per contract.
	limit = 250
	params := &vendorapi.GetOptionsChainParams{Limit: intPtr(limit)}
	req, err := vendorapi.NewGetOptionsChainRequest(v.base, underlying, params)
	if err != nil {
		return 0, err
	}
	return v.eachPage(ctx, req, func(raw json.RawMessage) error {
		var items []chainResult
		if err := json.Unmarshal(raw, &items); err != nil {
			return err
		}
		rows := make([]ChainRow, 0, len(items))
		for _, it := range items {
			r := ChainRow{
				Symbol:         it.Detail.Ticker,
				ExpirationDate: it.Detail.ExpirationDate,
				StrikePrice:    it.Detail.StrikePrice,
				ContractType:   it.Detail.ContractType,
				Multiplier:     it.Detail.SharesPerContract,
				IV:             it.ImpliedVolatility,
				OpenInterest:   it.OpenInterest,
				BreakEven:      it.BreakEvenPrice,
			}
			if r.Symbol == "" {
				r.Symbol = it.Ticker
			}
			if it.LastQuote != nil {
				r.QuoteTS = it.LastQuote.LastUpdated
				r.BidPrice = it.LastQuote.Bid
				r.BidSize = it.LastQuote.BidSize
				r.BidExchange = it.LastQuote.BidExchange
				r.AskPrice = it.LastQuote.Ask
				r.AskSize = it.LastQuote.AskSize
				r.AskExchange = it.LastQuote.AskExchange
				r.Midpoint = it.LastQuote.Midpoint
			}
			if it.LastTrade != nil {
				r.TradeTS = it.LastTrade.SipTimestamp
				r.LastTradePrice = it.LastTrade.Price
				r.LastTradeSize = it.LastTrade.Size
			}
			if it.Greeks != nil {
				r.Delta, r.Gamma, r.Theta, r.Vega, r.Rho = it.Greeks.Delta, it.Greeks.Gamma, it.Greeks.Theta, it.Greeks.Vega, it.Greeks.Rho
			}
			if it.UnderlyingAsset != nil {
				r.UnderlyingPrice = it.UnderlyingAsset.Price
				r.UnderlyingTicker = it.UnderlyingAsset.Ticker
				r.UnderlyingTS = it.UnderlyingAsset.LastUpdated
			}
			if r.UnderlyingTicker == "" {
				r.UnderlyingTicker = underlying
			}
			rows = append(rows, r)
		}
		return emit(rows)
	})
}
