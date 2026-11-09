package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

func errTrino(msg string) error { return fmt.Errorf("trino: %s", msg) }

// TrinoQuery returns every row of one statement, each cell already flattened to
// the protocol's string form (null -> nil). It is the read path the replay chain
// needs; `exec` is the write path.
func (s *TrinoSink) TrinoQuery(ctx context.Context, sql string) ([][]*string, error) {
	type resp struct {
		NextURI string      `json:"nextUri"`
		Data    [][]any     `json:"data"`
		Error   *trinoError `json:"error"`
	}
	body, err := s.post(ctx, sql)
	if err != nil {
		return nil, err
	}
	var r resp
	if err := jsonUnmarshal(body, &r); err != nil {
		return nil, err
	}
	out := append([][]*string{}, flatten(r.Data)...)
	for r.NextURI != "" {
		if r.Error != nil {
			return out, errTrino(r.Error.Message)
		}
		body, err = s.get(ctx, r.NextURI)
		if err != nil {
			return out, err
		}
		r = resp{}
		if err := jsonUnmarshal(body, &r); err != nil {
			return out, err
		}
		out = append(out, flatten(r.Data)...)
	}
	if r.Error != nil {
		return out, errTrino(r.Error.Message)
	}
	return out, nil
}

func tsFromString(v *string) int64 {
	if v == nil {
		return 0
	}
	t, err := time.Parse("2006-01-02 15:04:05.000000000", *v)
	if err != nil {
		t, err = time.Parse("2006-01-02 15:04:05.000", *v)
		if err != nil {
			return 0
		}
	}
	return t.UnixNano()
}

func strOf(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

func f64Of(v *string) *float64 {
	if v == nil {
		return nil
	}
	x, err := strconv.ParseFloat(*v, 64)
	if err != nil {
		return nil
	}
	return &x
}

func i32Of(v *string) *int32 {
	if v == nil {
		return nil
	}
	x, err := strconv.ParseInt(*v, 10, 32)
	if err != nil {
		return nil
	}
	out := int32(x)
	return &out
}

func i64Of(v *string) *int64 {
	if v == nil {
		return nil
	}
	x, err := strconv.ParseInt(*v, 10, 64)
	if err != nil {
		return nil
	}
	return &x
}

// post runs one statement and returns the first protocol response body.
func (s *TrinoSink) post(ctx context.Context, sql string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/v1/statement", strings.NewReader(sql))
	if err != nil {
		return nil, err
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
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("trino HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	return body, nil
}

// get drains one nextUri page.
func (s *TrinoSink) get(ctx context.Context, next string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, next, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Trino-User", "fino-recorder")
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("trino HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	return body, nil
}

// flatten turns Trino's JSON cells (strings, numbers, bools, null) into the
// protocol's string form. Numbers arrive as JSON numbers, not strings.
func flatten(in [][]any) [][]*string {
	out := make([][]*string, len(in))
	for i, row := range in {
		cells := make([]*string, len(row))
		for j, c := range row {
			if c == nil {
				continue
			}
			var s string
			switch v := c.(type) {
			case string:
				s = v
			case float64:
				s = strconv.FormatFloat(v, 'f', -1, 64)
			case bool:
				s = strconv.FormatBool(v)
			default:
				s = fmt.Sprint(v)
			}
			cells[j] = &s
		}
		out[i] = cells
	}
	return out
}
