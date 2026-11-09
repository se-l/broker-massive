package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "example/rpc/gen/massive/v1"
)

const schemaVersion = "1"

// cursorStore keeps the vendor's next_url server-side. The URL can carry the
// API key in its query string, so it must never reach a client.
type cursorStore struct {
	mu   sync.Mutex
	urls map[string]cursorEntry
}

type cursorEntry struct {
	url     string
	dataset string
	exp     time.Time
}

func newCursorStore() *cursorStore {
	return &cursorStore{urls: make(map[string]cursorEntry)}
}

func (c *cursorStore) mint(url, dataset string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	id := hex.EncodeToString(b[:])
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for k, v := range c.urls {
		if now.After(v.exp) {
			delete(c.urls, k)
		}
	}
	c.urls[id] = cursorEntry{url: url, dataset: dataset, exp: now.Add(10 * time.Minute)}
	return id
}

func (c *cursorStore) get(id string) (url, dataset string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.urls[id]
	if !ok || time.Now().After(v.exp) {
		delete(c.urls, id)
		return "", "", false
	}
	return v.url, v.dataset, true
}

type cachedSet struct {
	exp      time.Time
	captured int64
	batches  [][]byte
	pageRows []int64
	rows     int64
}

// DataServer implements massive.v1.MassiveData.
type DataServer struct {
	pb.UnimplementedMassiveDataServer
	vendor *Vendor
	cs     *cursorStore

	mu         sync.Mutex
	chainCache map[string]*cachedSet
	chainTTL   time.Duration
	snapCache  map[string]*cachedSet

	contractCache map[string]*cachedSet
	contractTTL   time.Duration
}

func NewDataServer(v *Vendor, chainTTL time.Duration) *DataServer {
	if chainTTL <= 0 {
		chainTTL = 30 * time.Second
	}
	return &DataServer{
		vendor:        v,
		cs:            newCursorStore(),
		chainCache:    make(map[string]*cachedSet),
		chainTTL:      chainTTL,
		snapCache:     make(map[string]*cachedSet),
		contractCache: make(map[string]*cachedSet),
		contractTTL:   time.Hour,
	}
}

func checkVersion(v string) error {
	if v != "" && v != schemaVersion {
		return status.Errorf(codes.FailedPrecondition, "schema_version %q, server speaks %q", v, schemaVersion)
	}
	return nil
}

func (s *DataServer) Fetch(req *pb.FetchRequest, stream pb.MassiveData_FetchServer) error {
	if err := checkVersion(req.SchemaVersion); err != nil {
		return err
	}
	ctx := stream.Context()

	var page int64
	send := func(data []byte, rows int64, cursor string) error {
		page++
		return stream.Send(&pb.Batch{
			ArrowIpc:      data,
			Rows:          rows,
			Page:          page,
			Cursor:        cursor,
			SchemaVersion: schemaVersion,
			CapturedAtNs:  time.Now().UnixNano(),
		})
	}

	// Resume: the cursor already names the next vendor page.
	if req.Cursor != "" {
		url, dataset, ok := s.cs.get(req.Cursor)
		if !ok {
			return status.Error(codes.NotFound, "cursor expired or unknown")
		}
		if req.Dataset != "" && req.Dataset != dataset {
			return status.Errorf(codes.InvalidArgument, "cursor belongs to dataset %q", dataset)
		}
		first, err := s.vendor.nextURL(ctx, url)
		if err != nil {
			return status.Errorf(codes.Internal, "resume cursor: %v", err)
		}
		return s.streamFetch(ctx, dataset, first, send)
	}

	if req.StartNs == 0 || req.EndNs == 0 || req.EndNs < req.StartNs {
		return status.Error(codes.InvalidArgument, "start_ns and end_ns are required (epoch ns) and end_ns >= start_ns")
	}
	if len(req.Symbols) == 0 {
		return status.Error(codes.InvalidArgument, "no symbols")
	}
	for _, symbol := range req.Symbols {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		first, err := s.vendor.FirstRequest(ctx, req.Dataset, symbol, req.StartNs, req.EndNs, int(req.Limit), req.Descending)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "%s: %v", symbol, err)
		}
		if err := s.streamFetch(ctx, req.Dataset, first, send); err != nil {
			return err
		}
	}
	return nil
}

// streamFetch walks one symbol's cursor chain, converting each vendor page to
// an Arrow batch and emitting a resume cursor for the next page.
func (s *DataServer) streamFetch(ctx context.Context, dataset string, first *http.Request, send func([]byte, int64, string) error) error {
	req := first
	for req != nil {
		body, err := s.vendor.do(ctx, req)
		if err != nil {
			return status.Errorf(codes.Unavailable, "vendor: %v", err)
		}
		var env struct {
			Results json.RawMessage `json:"results"`
			NextURL string          `json:"next_url"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			return status.Errorf(codes.Internal, "decode page: %v", err)
		}
		data, rows, err := buildBatch(dataset, env.Results)
		if err != nil {
			return status.Errorf(codes.Internal, "arrow: %v", err)
		}
		cursor := ""
		if env.NextURL != "" {
			cursor = s.cs.mint(env.NextURL, dataset)
		}
		if rows > 0 {
			if err := send(data, rows, cursor); err != nil {
				return err
			}
		}
		if env.NextURL == "" {
			return nil
		}
		next, err := s.vendor.nextURL(ctx, env.NextURL)
		if err != nil {
			return status.Errorf(codes.Internal, "next page: %v", err)
		}
		req = next
	}
	return nil
}

func buildBatch(dataset string, raw json.RawMessage) ([]byte, int64, error) {
	if len(raw) == 0 {
		return nil, 0, nil
	}
	switch dataset {
	case "option_quote":
		var rows []OptionQuoteRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, 0, err
		}
		return buildOptionQuotes(rows)
	case "option_trade":
		var rows []OptionTradeRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, 0, err
		}
		return buildOptionTrades(rows)
	case "equity_quote":
		var rows []EquityQuoteRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, 0, err
		}
		return buildEquityQuotes(rows)
	case "equity_trade":
		var rows []EquityTradeRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, 0, err
		}
		return buildEquityTrades(rows)
	default:
		return nil, 0, fmt.Errorf("unknown dataset %q", dataset)
	}
}

func (s *DataServer) sendCached(stream interface {
	Send(*pb.Batch) error
}, c *cachedSet) error {
	for i, b := range c.batches {
		rows := c.rows
		if i < len(c.pageRows) {
			rows = c.pageRows[i]
		}
		batch := &pb.Batch{ArrowIpc: b, Rows: rows, Page: int64(i + 1), SchemaVersion: schemaVersion}
		if c.captured != 0 {
			batch.CapturedAtNs = c.captured
		}
		if err := stream.Send(batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *DataServer) Chain(req *pb.ChainRequest, stream pb.MassiveData_ChainServer) error {
	if err := checkVersion(req.SchemaVersion); err != nil {
		return err
	}
	if req.Underlying == "" {
		return status.Error(codes.InvalidArgument, "underlying is required")
	}
	ctx := stream.Context()
	limit := int(req.Limit)
	if limit <= 0 || limit > 250 {
		limit = 250
	}

	key := fmt.Sprintf("%s|%d", req.Underlying, limit)
	s.mu.Lock()
	if c := s.chainCache[key]; c != nil && time.Now().Before(c.exp) {
		s.mu.Unlock()
		return s.sendCached(stream, c)
	}
	s.mu.Unlock()

	captured := time.Now().UnixNano()
	var batches [][]byte
	var pageRows []int64
	var rows int64
	_, err := s.vendor.Chain(ctx, req.Underlying, limit, func(page []ChainRow) error {
		data, n, err := buildChain(page, captured)
		if err != nil {
			return err
		}
		batches = append(batches, data)
		pageRows = append(pageRows, n)
		rows += n
		return nil
	})
	if err != nil {
		return status.Errorf(codes.Unavailable, "chain: %v", err)
	}

	c := &cachedSet{exp: time.Now().Add(s.chainTTL), captured: captured, batches: batches, pageRows: pageRows, rows: rows}
	s.mu.Lock()
	s.chainCache[key] = c
	s.mu.Unlock()
	return s.sendCached(stream, c)
}

// ChainSnapshot returns the whole chain as ONE lean Arrow batch. The vendor
// pages at 250 contracts, so the service walks next_url server-side; the client
// sees a single table.
func (s *DataServer) ChainSnapshot(req *pb.ChainSnapshotRequest, stream pb.MassiveData_ChainSnapshotServer) error {
	if err := checkVersion(req.SchemaVersion); err != nil {
		return err
	}
	if req.Underlying == "" {
		return status.Error(codes.InvalidArgument, "underlying is required")
	}
	key := req.Underlying
	s.mu.Lock()
	if c := s.snapCache[key]; c != nil && time.Now().Before(c.exp) {
		s.mu.Unlock()
		return s.sendCached(stream, c)
	}
	s.mu.Unlock()

	ctx := stream.Context()
	captured := time.Now().UnixNano()
	rows, err := s.vendor.ChainRows(ctx, req.Underlying)
	if err != nil {
		return status.Errorf(codes.Unavailable, "chain: %v", err)
	}
	if len(rows) == 0 {
		return status.Errorf(codes.NotFound, "no contracts for %s", req.Underlying)
	}
	for i := range rows {
		if rows[i].UnderlyingTicker == "" {
			rows[i].UnderlyingTicker = req.Underlying
		}
	}
	data, n, err := buildChainSnapshot(rows, captured)
	if err != nil {
		return status.Errorf(codes.Internal, "arrow: %v", err)
	}
	c := &cachedSet{exp: time.Now().Add(s.chainTTL), captured: captured, batches: [][]byte{data}, rows: n}
	s.mu.Lock()
	s.snapCache[key] = c
	s.mu.Unlock()
	return s.sendCached(stream, c)
}

func (s *DataServer) Contracts(req *pb.ContractsRequest, stream pb.MassiveData_ContractsServer) error {
	if err := checkVersion(req.SchemaVersion); err != nil {
		return err
	}
	if req.Underlying == "" {
		return status.Error(codes.InvalidArgument, "underlying is required")
	}
	ctx := stream.Context()

	key := fmt.Sprintf("%s|%s|%s|%s|%d", req.Underlying, req.AsOf, req.ExpiryFrom, req.ExpiryTo, req.Limit)
	s.mu.Lock()
	if c := s.contractCache[key]; c != nil && time.Now().Before(c.exp) {
		s.mu.Unlock()
		return s.sendCached(stream, c)
	}
	s.mu.Unlock()

	var batches [][]byte
	var pageRows []int64
	var rows int64
	_, err := s.vendor.Contracts(ctx, req.Underlying, req.AsOf, req.ExpiryFrom, req.ExpiryTo, int(req.Limit), func(page []OptionContractRow) error {
		data, n, err := buildContracts(page)
		if err != nil {
			return err
		}
		batches = append(batches, data)
		pageRows = append(pageRows, n)
		rows += n
		return nil
	})
	if err != nil {
		return status.Errorf(codes.Unavailable, "contracts: %v", err)
	}

	c := &cachedSet{exp: time.Now().Add(s.contractTTL), batches: batches, pageRows: pageRows, rows: rows}
	s.mu.Lock()
	s.contractCache[key] = c
	s.mu.Unlock()
	return s.sendCached(stream, c)
}
