package main

import (
	"bytes"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func field(name string, typ arrow.DataType, nullable bool) arrow.Field {
	return arrow.Field{Name: name, Type: typ, Nullable: nullable}
}

var optionQuoteSchema = arrow.NewSchema([]arrow.Field{
	field("sip_timestamp_ns", arrow.PrimitiveTypes.Int64, false),
	field("sequence_number", arrow.PrimitiveTypes.Int64, true),
	field("bid_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("bid_size", arrow.PrimitiveTypes.Int32, true),
	field("bid_exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("ask_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("ask_size", arrow.PrimitiveTypes.Int32, true),
	field("ask_exchange_id", arrow.PrimitiveTypes.Int32, true),
}, nil)

var equityQuoteSchema = arrow.NewSchema([]arrow.Field{
	field("sip_timestamp_ns", arrow.PrimitiveTypes.Int64, false),
	field("participant_timestamp_ns", arrow.PrimitiveTypes.Int64, true),
	field("sequence_number", arrow.PrimitiveTypes.Int32, true),
	field("bid_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("bid_size", arrow.PrimitiveTypes.Int32, true),
	field("bid_exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("ask_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("ask_size", arrow.PrimitiveTypes.Int32, true),
	field("ask_exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("conditions", arrow.ListOf(arrow.PrimitiveTypes.Int32), true),
	field("tape", arrow.PrimitiveTypes.Int32, true),
}, nil)

var optionTradeSchema = arrow.NewSchema([]arrow.Field{
	field("sip_timestamp_ns", arrow.PrimitiveTypes.Int64, false),
	field("sequence_number", arrow.PrimitiveTypes.Int64, true),
	field("price_bp", arrow.PrimitiveTypes.Int32, true),
	field("size", arrow.PrimitiveTypes.Int32, true),
	field("exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("conditions", arrow.ListOf(arrow.PrimitiveTypes.Int32), true),
	field("correction", arrow.PrimitiveTypes.Int32, true),
}, nil)

var equityTradeSchema = arrow.NewSchema([]arrow.Field{
	field("sip_timestamp_ns", arrow.PrimitiveTypes.Int64, false),
	field("participant_timestamp_ns", arrow.PrimitiveTypes.Int64, true),
	field("sequence_number", arrow.PrimitiveTypes.Int32, true),
	field("price_bp", arrow.PrimitiveTypes.Int32, true),
	field("size", arrow.PrimitiveTypes.Int32, true),
	field("exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("trade_id", arrow.PrimitiveTypes.Int64, true),
	field("conditions", arrow.ListOf(arrow.PrimitiveTypes.Int32), true),
	field("tape", arrow.PrimitiveTypes.Int32, true),
}, nil)

var contractSchema = arrow.NewSchema([]arrow.Field{
	field("ticker", arrow.BinaryTypes.String, false),
	field("underlying", arrow.BinaryTypes.String, true),
	field("expiry", arrow.FixedWidthTypes.Date32, true),
	field("strike_bp", arrow.PrimitiveTypes.Int32, true),
	field("is_call", arrow.FixedWidthTypes.Boolean, true),
	field("multiplier", arrow.PrimitiveTypes.Int32, true),
	field("exercise_style", arrow.BinaryTypes.String, true),
}, nil)

var chainSchema = arrow.NewSchema([]arrow.Field{
	field("snapshot_ts_ns", arrow.PrimitiveTypes.Int64, false),
	field("symbol", arrow.BinaryTypes.String, false),
	field("quote_ts_ns", arrow.PrimitiveTypes.Int64, true),
	field("trade_ts_ns", arrow.PrimitiveTypes.Int64, true),
	field("bid_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("bid_size", arrow.PrimitiveTypes.Int32, true),
	field("bid_exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("ask_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("ask_size", arrow.PrimitiveTypes.Int32, true),
	field("ask_exchange_id", arrow.PrimitiveTypes.Int32, true),
	field("mid_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("last_trade_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("last_trade_size", arrow.PrimitiveTypes.Int32, true),
	field("implied_volatility", arrow.PrimitiveTypes.Float64, true),
	field("delta", arrow.PrimitiveTypes.Float64, true),
	field("gamma", arrow.PrimitiveTypes.Float64, true),
	field("theta", arrow.PrimitiveTypes.Float64, true),
	field("vega", arrow.PrimitiveTypes.Float64, true),
	field("rho", arrow.PrimitiveTypes.Float64, true),
	field("open_interest", arrow.PrimitiveTypes.Int64, true),
	field("break_even_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("underlying_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("expiry", arrow.FixedWidthTypes.Date32, true),
	field("strike_bp", arrow.PrimitiveTypes.Int32, true),
	field("contract_type", arrow.BinaryTypes.String, true),
	field("multiplier", arrow.PrimitiveTypes.Int32, true),
}, nil)

func finish(rb *array.RecordBuilder, schema *arrow.Schema) ([]byte, int64, error) {
	rec := rb.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Write(rec); err != nil {
		return nil, 0, fmt.Errorf("arrow write: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, 0, fmt.Errorf("arrow close: %w", err)
	}
	return buf.Bytes(), rec.NumRows(), nil
}

func appendI32(b *array.Int32Builder, v *int32) {
	if v == nil {
		b.AppendNull()
		return
	}
	b.Append(*v)
}

func appendI64(b *array.Int64Builder, v *int64) {
	if v == nil {
		b.AppendNull()
		return
	}
	b.Append(*v)
}

func appendF64(b *array.Float64Builder, v *float64) {
	if v == nil {
		b.AppendNull()
		return
	}
	b.Append(*v)
}

func appendString(b *array.StringBuilder, v *string) {
	if v == nil {
		b.AppendNull()
		return
	}
	b.Append(*v)
}

func appendDate32(b *array.Date32Builder, ymd string) {
	if ymd == "" {
		b.AppendNull()
		return
	}
	t, err := time.Parse("2006-01-02", ymd)
	if err != nil {
		b.AppendNull()
		return
	}
	b.Append(arrow.Date32(t.Unix() / 86400))
}

func appendConditions(b *array.ListBuilder, values []int32) {
	if len(values) == 0 {
		b.AppendNull()
		return
	}
	b.Append(true)
	vb := b.ValueBuilder().(*array.Int32Builder)
	for _, v := range values {
		vb.Append(v)
	}
}

// ---- builders -------------------------------------------------------------

func buildOptionQuotes(rows []OptionQuoteRow) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, optionQuoteSchema)
	defer rb.Release()

	ts := rb.Field(0).(*array.Int64Builder)
	seq := rb.Field(1).(*array.Int64Builder)
	bpBid := rb.Field(2).(*array.Int32Builder)
	bs := rb.Field(3).(*array.Int32Builder)
	bx := rb.Field(4).(*array.Int32Builder)
	bpAsk := rb.Field(5).(*array.Int32Builder)
	as := rb.Field(6).(*array.Int32Builder)
	ax := rb.Field(7).(*array.Int32Builder)

	for _, r := range rows {
		ts.Append(r.SipTimestamp)
		appendI64(seq, r.SequenceNumber)
		appendI32(bpBid, bp(r.BidPrice))
		appendI32(bs, r.BidSize)
		appendI32(bx, r.BidExchange)
		appendI32(bpAsk, bp(r.AskPrice))
		appendI32(as, r.AskSize)
		appendI32(ax, r.AskExchange)
	}
	return finish(rb, optionQuoteSchema)
}

func buildEquityQuotes(rows []EquityQuoteRow) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, equityQuoteSchema)
	defer rb.Release()

	ts := rb.Field(0).(*array.Int64Builder)
	pts := rb.Field(1).(*array.Int64Builder)
	seq := rb.Field(2).(*array.Int32Builder)
	bpBid := rb.Field(3).(*array.Int32Builder)
	bs := rb.Field(4).(*array.Int32Builder)
	bx := rb.Field(5).(*array.Int32Builder)
	bpAsk := rb.Field(6).(*array.Int32Builder)
	as := rb.Field(7).(*array.Int32Builder)
	ax := rb.Field(8).(*array.Int32Builder)
	cond := rb.Field(9).(*array.ListBuilder)
	tape := rb.Field(10).(*array.Int32Builder)

	for _, r := range rows {
		ts.Append(r.SipTimestamp)
		appendI64(pts, r.ParticipantTS)
		appendI32(seq, r.SequenceNumber)
		appendI32(bpBid, bp(r.BidPrice))
		appendI32(bs, r.BidSize)
		appendI32(bx, r.BidExchange)
		appendI32(bpAsk, bp(r.AskPrice))
		appendI32(as, r.AskSize)
		appendI32(ax, r.AskExchange)
		appendConditions(cond, r.Conditions)
		appendI32(tape, r.Tape)
	}
	return finish(rb, equityQuoteSchema)
}

func buildOptionTrades(rows []OptionTradeRow) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, optionTradeSchema)
	defer rb.Release()

	ts := rb.Field(0).(*array.Int64Builder)
	seq := rb.Field(1).(*array.Int64Builder)
	px := rb.Field(2).(*array.Int32Builder)
	sz := rb.Field(3).(*array.Int32Builder)
	ex := rb.Field(4).(*array.Int32Builder)
	cond := rb.Field(5).(*array.ListBuilder)
	corr := rb.Field(6).(*array.Int32Builder)

	for _, r := range rows {
		ts.Append(r.SipTimestamp)
		appendI64(seq, r.SequenceNumber)
		appendI32(px, bp(r.Price))
		appendI32(sz, r.Size)
		appendI32(ex, r.Exchange)
		appendConditions(cond, r.Conditions)
		appendI32(corr, r.Correction)
	}
	return finish(rb, optionTradeSchema)
}

func buildEquityTrades(rows []EquityTradeRow) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, equityTradeSchema)
	defer rb.Release()

	ts := rb.Field(0).(*array.Int64Builder)
	pts := rb.Field(1).(*array.Int64Builder)
	seq := rb.Field(2).(*array.Int32Builder)
	px := rb.Field(3).(*array.Int32Builder)
	sz := rb.Field(4).(*array.Int32Builder)
	ex := rb.Field(5).(*array.Int32Builder)
	id := rb.Field(6).(*array.Int64Builder)
	cond := rb.Field(7).(*array.ListBuilder)
	tape := rb.Field(8).(*array.Int32Builder)

	for _, r := range rows {
		ts.Append(r.SipTimestamp)
		appendI64(pts, r.ParticipantTS)
		appendI32(seq, r.SequenceNum)
		appendI32(px, bp(r.Price))
		appendI32(sz, r.Size)
		appendI32(ex, r.Exchange)
		appendI64(id, parseInt64(r.ID))
		appendConditions(cond, r.Conditions)
		appendI32(tape, r.Tape)
	}
	return finish(rb, equityTradeSchema)
}

func buildContracts(rows []OptionContractRow) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, contractSchema)
	defer rb.Release()

	ticker := rb.Field(0).(*array.StringBuilder)
	under := rb.Field(1).(*array.StringBuilder)
	expiry := rb.Field(2).(*array.Date32Builder)
	strike := rb.Field(3).(*array.Int32Builder)
	call := rb.Field(4).(*array.BooleanBuilder)
	mult := rb.Field(5).(*array.Int32Builder)
	style := rb.Field(6).(*array.StringBuilder)

	for _, r := range rows {
		ticker.Append(r.Ticker)
		if r.Underlying == "" {
			under.AppendNull()
		} else {
			under.Append(r.Underlying)
		}
		appendDate32(expiry, r.ExpirationDate)
		strike.Append(bpValue(r.StrikePrice))
		switch r.ContractType {
		case "call":
			call.Append(true)
		case "put":
			call.Append(false)
		default:
			call.AppendNull()
		}
		appendI32(mult, r.SharesPerContract)
		appendString(style, r.ExerciseStyle)
	}
	return finish(rb, contractSchema)
}

func buildChain(rows []ChainRow, snapshotTS int64) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, chainSchema)
	defer rb.Release()

	snap := rb.Field(0).(*array.Int64Builder)
	sym := rb.Field(1).(*array.StringBuilder)
	qts := rb.Field(2).(*array.Int64Builder)
	tts := rb.Field(3).(*array.Int64Builder)
	bpBid := rb.Field(4).(*array.Int32Builder)
	bs := rb.Field(5).(*array.Int32Builder)
	bx := rb.Field(6).(*array.Int32Builder)
	bpAsk := rb.Field(7).(*array.Int32Builder)
	as := rb.Field(8).(*array.Int32Builder)
	ax := rb.Field(9).(*array.Int32Builder)
	mid := rb.Field(10).(*array.Int32Builder)
	lpx := rb.Field(11).(*array.Int32Builder)
	lsz := rb.Field(12).(*array.Int32Builder)
	iv := rb.Field(13).(*array.Float64Builder)
	delta := rb.Field(14).(*array.Float64Builder)
	gamma := rb.Field(15).(*array.Float64Builder)
	theta := rb.Field(16).(*array.Float64Builder)
	vega := rb.Field(17).(*array.Float64Builder)
	rho := rb.Field(18).(*array.Float64Builder)
	oi := rb.Field(19).(*array.Int64Builder)
	be := rb.Field(20).(*array.Int32Builder)
	upx := rb.Field(21).(*array.Int32Builder)
	expiry := rb.Field(22).(*array.Date32Builder)
	strike := rb.Field(23).(*array.Int32Builder)
	ctype := rb.Field(24).(*array.StringBuilder)
	mult := rb.Field(25).(*array.Int32Builder)

	for _, r := range rows {
		snap.Append(snapshotTS)
		sym.Append(r.Symbol)
		appendI64(qts, r.QuoteTS)
		appendI64(tts, r.TradeTS)
		appendI32(bpBid, bp(r.BidPrice))
		appendI32(bs, r.BidSize)
		appendI32(bx, r.BidExchange)
		appendI32(bpAsk, bp(r.AskPrice))
		appendI32(as, r.AskSize)
		appendI32(ax, r.AskExchange)
		appendI32(mid, bp(r.Midpoint))
		appendI32(lpx, bp(r.LastTradePrice))
		appendI32(lsz, r.LastTradeSize)
		appendF64(iv, r.IV)
		appendF64(delta, r.Delta)
		appendF64(gamma, r.Gamma)
		appendF64(theta, r.Theta)
		appendF64(vega, r.Vega)
		appendF64(rho, r.Rho)
		appendI64(oi, r.OpenInterest)
		appendI32(be, bp(r.BreakEven))
		appendI32(upx, bp(r.UnderlyingPrice))
		appendDate32(expiry, r.ExpirationDate)
		appendI32(strike, bp(r.StrikePrice))
		if r.ContractType == "" {
			ctype.AppendNull()
		} else {
			ctype.Append(r.ContractType)
		}
		appendI32(mult, r.Multiplier)
	}
	return finish(rb, chainSchema)
}

// chainSnapshotSchema is the lean contract for MassiveData/ChainSnapshot:
// exactly the fields a chain consumer needs, flattened. Expiry/strike/right are
// included because the OSI ticker encodes them and every consumer would
// otherwise parse the ticker again.
var chainSnapshotSchema = arrow.NewSchema([]arrow.Field{
	field("snapshot_ts_ns", arrow.PrimitiveTypes.Int64, false),
	field("symbol", arrow.BinaryTypes.String, false),
	field("expiry", arrow.FixedWidthTypes.Date32, true),
	field("strike_bp", arrow.PrimitiveTypes.Int32, true),
	field("contract_type", arrow.BinaryTypes.String, true),
	field("bid_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("bid_size", arrow.PrimitiveTypes.Int32, true),
	field("ask_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("ask_size", arrow.PrimitiveTypes.Int32, true),
	field("quote_ts_ns", arrow.PrimitiveTypes.Int64, true),
	field("underlying_ticker", arrow.BinaryTypes.String, true),
	field("underlying_price_bp", arrow.PrimitiveTypes.Int32, true),
	field("underlying_ts_ns", arrow.PrimitiveTypes.Int64, true),
}, nil)

func buildChainSnapshot(rows []ChainRow, snapshotTS int64) ([]byte, int64, error) {
	rb := array.NewRecordBuilder(memory.DefaultAllocator, chainSnapshotSchema)
	defer rb.Release()

	snap := rb.Field(0).(*array.Int64Builder)
	sym := rb.Field(1).(*array.StringBuilder)
	expiry := rb.Field(2).(*array.Date32Builder)
	strike := rb.Field(3).(*array.Int32Builder)
	ctype := rb.Field(4).(*array.StringBuilder)
	bpBid := rb.Field(5).(*array.Int32Builder)
	bs := rb.Field(6).(*array.Int32Builder)
	bpAsk := rb.Field(7).(*array.Int32Builder)
	as := rb.Field(8).(*array.Int32Builder)
	qts := rb.Field(9).(*array.Int64Builder)
	utick := rb.Field(10).(*array.StringBuilder)
	upx := rb.Field(11).(*array.Int32Builder)
	uts := rb.Field(12).(*array.Int64Builder)

	for _, r := range rows {
		snap.Append(snapshotTS)
		sym.Append(r.Symbol)
		appendDate32(expiry, r.ExpirationDate)
		appendI32(strike, bp(r.StrikePrice))
		if r.ContractType == "" {
			ctype.AppendNull()
		} else {
			ctype.Append(r.ContractType)
		}
		appendI32(bpBid, bp(r.BidPrice))
		appendI32(bs, r.BidSize)
		appendI32(bpAsk, bp(r.AskPrice))
		appendI32(as, r.AskSize)
		appendI64(qts, r.QuoteTS)
		if r.UnderlyingTicker == "" {
			utick.AppendNull()
		} else {
			utick.Append(r.UnderlyingTicker)
		}
		appendI32(upx, bp(r.UnderlyingPrice))
		appendI64(uts, r.UnderlyingTS)
	}
	return finish(rb, chainSnapshotSchema)
}
