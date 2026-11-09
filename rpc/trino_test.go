package main

import (
	"strings"
	"testing"
)

func TestBuildInsertEscapesAndNulls(t *testing.T) {
	bid := int32(123400)
	rows := []Snapshot{{
		Symbol:         "O:ABT'X",
		BidPrice:       i32(123400),
		BidSize:        &bid,
		ExpirationDate: "2026-11-06",
		ContractType:   "call",
	}}
	sql := buildInsert("r2.market.option_quote_snapshot", "ABT", 1793511651784822354, rows)

	if !strings.HasPrefix(sql, "INSERT INTO r2.market.option_quote_snapshot (") {
		t.Fatalf("unexpected prefix: %s", sql[:60])
	}
	if !strings.Contains(sql, "'O:ABT''X'") {
		t.Fatalf("quote not escaped: %s", sql)
	}
	if !strings.Contains(sql, "TIMESTAMP '2026-11-01 05:40:51.784822354'") {
		t.Fatalf("snapshot timestamp missing: %s", sql)
	}
	if !strings.Contains(sql, "123400") {
		t.Fatalf("basis points not written: %s", sql)
	}
	if !strings.Contains(sql, "DATE '2026-11-06'") {
		t.Fatalf("date not written: %s", sql)
	}
	// 27 columns -> 26 commas inside each tuple.
	values := sql[strings.Index(sql, "VALUES ")+len("VALUES "):]
	if strings.Count(values, ",") != len(snapshotColumns)-1 {
		t.Fatalf("column/value arity mismatch: %s", values)
	}
}

func TestQualifiedTableRejectsInjection(t *testing.T) {
	for _, bad := range []string{"", "market.t", "r2.market.t; DROP TABLE x", "r2..t"} {
		if qualifiedTable.MatchString(bad) {
			t.Errorf("accepted invalid table %q", bad)
		}
	}
	if !qualifiedTable.MatchString("r2.market.option_quote_snapshot") {
		t.Error("rejected a valid table")
	}
}

func i32(v int32) *int32 { return &v }
