package main

import (
	"bytes"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// decodeChainIPC is the inverse of buildChain: it reads every record batch in
// an Arrow IPC stream and reconstructs the SQL-ready rows. The injector uses it
// on messages published by the recorder.
func decodeChainIPC(data []byte) ([]Snapshot, int64, error) {
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, 0, fmt.Errorf("arrow reader: %w", err)
	}
	defer r.Release()

	var out []Snapshot
	for r.Next() {
		rec := r.Record()
		n := int(rec.NumRows())
		cols := rec.Columns()

		// Column order is chainSchema; assert the types once so a schema change
		// fails loudly instead of silently shifting columns.
		ts := cols[0].(*array.Int64)
		sym := cols[1].(*array.String)
		qts := cols[2].(*array.Int64)
		tts := cols[3].(*array.Int64)
		bpBid := cols[4].(*array.Int32)
		bs := cols[5].(*array.Int32)
		bx := cols[6].(*array.Int32)
		bpAsk := cols[7].(*array.Int32)
		as := cols[8].(*array.Int32)
		ax := cols[9].(*array.Int32)
		mid := cols[10].(*array.Int32)
		lpx := cols[11].(*array.Int32)
		lsz := cols[12].(*array.Int32)
		iv := cols[13].(*array.Float64)
		delta := cols[14].(*array.Float64)
		gamma := cols[15].(*array.Float64)
		theta := cols[16].(*array.Float64)
		vega := cols[17].(*array.Float64)
		rho := cols[18].(*array.Float64)
		oi := cols[19].(*array.Int64)
		be := cols[20].(*array.Int32)
		upx := cols[21].(*array.Int32)
		expiry := cols[22].(*array.Date32)
		strike := cols[23].(*array.Int32)
		ctype := cols[24].(*array.String)
		mult := cols[25].(*array.Int32)
		_ = ts

		for i := 0; i < n; i++ {
			row := Snapshot{
				Symbol:          sym.Value(i),
				QuoteTS:         i64Opt(qts, i),
				TradeTS:         i64Opt(tts, i),
				BidPrice:        i32Opt(bpBid, i),
				BidSize:         i32Opt(bs, i),
				BidExchange:     i32Opt(bx, i),
				AskPrice:        i32Opt(bpAsk, i),
				AskSize:         i32Opt(as, i),
				AskExchange:     i32Opt(ax, i),
				Midpoint:        i32Opt(mid, i),
				LastTradePrice:  i32Opt(lpx, i),
				LastTradeSize:   i32Opt(lsz, i),
				IV:              f64Opt(iv, i),
				Delta:           f64Opt(delta, i),
				Gamma:           f64Opt(gamma, i),
				Theta:           f64Opt(theta, i),
				Vega:            f64Opt(vega, i),
				Rho:             f64Opt(rho, i),
				OpenInterest:    i64Opt(oi, i),
				BreakEven:       i32Opt(be, i),
				UnderlyingPrice: i32Opt(upx, i),
				ExpirationDate:  dateOpt(expiry, i),
				StrikePrice:     i32Opt(strike, i),
				ContractType:    ctype.Value(i),
				Multiplier:      i32Opt(mult, i),
			}
			if ctype.IsNull(i) {
				row.ContractType = ""
			}
			out = append(out, row)
		}
	}
	if err := r.Err(); err != nil {
		return nil, 0, fmt.Errorf("arrow read: %w", err)
	}
	return out, int64(len(out)), nil
}

func i32Opt(b *array.Int32, i int) *int32 {
	if b.IsNull(i) {
		return nil
	}
	v := b.Value(i)
	return &v
}

func i64Opt(b *array.Int64, i int) *int64 {
	if b.IsNull(i) {
		return nil
	}
	v := b.Value(i)
	return &v
}

func f64Opt(b *array.Float64, i int) *float64 {
	if b.IsNull(i) {
		return nil
	}
	v := b.Value(i)
	return &v
}

func dateOpt(b *array.Date32, i int) string {
	if b.IsNull(i) {
		return ""
	}
	return arrow.Date32(b.Value(i)).FormattedString()
}
