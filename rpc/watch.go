package main

import (
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	massivews "github.com/massive-com/client-go/v3/websocket"
	"github.com/massive-com/client-go/v3/websocket/models"

	pb "example/rpc/gen/massive/v1"
)

// WatchServer keeps one websocket connection for stock trades and fans it out
// to every Watch stream. Subscriptions are reference counted so one client
// closing does not unsubscribe a symbol another client still watches.
//
// This is a second websocket connection next to broker-massive's shards. If the
// account's socket budget is tight, run this service with WATCH_DISABLED=1 and
// poll Chain instead.
type WatchServer struct {
	pb.UnimplementedEquityWatchServer

	key  string
	feed massivews.Feed
	log  *logrus.Logger

	mu       sync.Mutex
	client   *massivews.Client
	subs     map[string]int
	watchers map[string]map[chan *pb.EquityTrade]struct{}
	closed   bool
}

func NewWatchServer(key string, feed massivews.Feed, log *logrus.Logger) *WatchServer {
	return &WatchServer{
		key:      key,
		feed:     feed,
		log:      log,
		subs:     make(map[string]int),
		watchers: make(map[string]map[chan *pb.EquityTrade]struct{}),
	}
}

func (w *WatchServer) Watch(req *pb.WatchRequest, stream grpc.ServerStreamingServer[pb.EquityTrade]) error {
	if len(req.Symbols) == 0 {
		return status.Error(codes.InvalidArgument, "no symbols")
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return status.Error(codes.Unavailable, "watch service is shut down")
	}
	if err := w.ensureClientLocked(); err != nil {
		w.mu.Unlock()
		return status.Errorf(codes.Unavailable, "websocket: %v", err)
	}
	ch := make(chan *pb.EquityTrade, 1024)
	for _, s := range req.Symbols {
		if w.subs[s] == 0 {
			if err := w.client.Subscribe(massivews.StocksTrades, s); err != nil {
				w.mu.Unlock()
				return status.Errorf(codes.Unavailable, "subscribe %s: %v", s, err)
			}
		}
		w.subs[s]++
		if w.watchers[s] == nil {
			w.watchers[s] = make(map[chan *pb.EquityTrade]struct{})
		}
		w.watchers[s][ch] = struct{}{}
	}
	w.mu.Unlock()

	defer func() {
		w.mu.Lock()
		for _, s := range req.Symbols {
			if set := w.watchers[s]; set != nil {
				delete(set, ch)
				if len(set) == 0 {
					delete(w.watchers, s)
				}
			}
			if w.subs[s] > 0 {
				w.subs[s]--
				if w.subs[s] == 0 && w.client != nil {
					if err := w.client.Unsubscribe(massivews.StocksTrades, s); err != nil {
						w.log.WithError(err).WithField("symbol", s).Warn("unsubscribe")
					}
				}
			}
		}
		w.mu.Unlock()
	}()

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return nil
		case t, ok := <-ch:
			if !ok {
				return status.Error(codes.Unavailable, "websocket connection lost")
			}
			if err := stream.Send(t); err != nil {
				return err
			}
		}
	}
}

func (w *WatchServer) ensureClientLocked() error {
	if w.client != nil {
		return nil
	}
	c, err := massivews.New(massivews.Config{
		APIKey: w.key,
		Feed:   w.feed,
		Market: massivews.Stocks,
		Log:    w.log,
	})
	if err != nil {
		return err
	}
	if err := c.Connect(); err != nil {
		c.Close()
		return err
	}
	w.client = c
	go w.pump(c)
	return nil
}

func (w *WatchServer) pump(c *massivews.Client) {
	for {
		select {
		case err, ok := <-c.Error():
			if !ok {
				w.dropClient(c)
				return
			}
			if err != nil {
				w.log.WithError(err).Error("equity watch websocket error")
				w.dropClient(c)
				return
			}
		case msg, ok := <-c.Output():
			if !ok {
				w.dropClient(c)
				return
			}
			t, ok := toEquityTrade(msg)
			if !ok {
				continue
			}
			w.mu.Lock()
			for ch := range w.watchers[t.Symbol] {
				select {
				case ch <- t:
				default: // slow consumer: drop rather than stall the pump
				}
			}
			w.mu.Unlock()
		}
	}
}

// dropClient closes every watcher channel so active streams end with
// UNAVAILABLE instead of hanging on a dead socket.
func (w *WatchServer) dropClient(c *massivews.Client) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.client != c {
		return
	}
	w.client = nil
	c.Close()
	for _, set := range w.watchers {
		for ch := range set {
			close(ch)
		}
	}
	w.watchers = make(map[string]map[chan *pb.EquityTrade]struct{})
	w.subs = make(map[string]int)
}

func (w *WatchServer) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.client != nil {
		w.client.Close()
		w.client = nil
	}
	for _, set := range w.watchers {
		for ch := range set {
			close(ch)
		}
	}
	w.watchers = make(map[string]map[chan *pb.EquityTrade]struct{})
}

func toEquityTrade(msg any) (*pb.EquityTrade, bool) {
	var t models.EquityTrade
	switch v := msg.(type) {
	case models.EquityTrade:
		t = v
	case *models.EquityTrade:
		if v == nil {
			return nil, false
		}
		t = *v
	default:
		return nil, false
	}
	if t.Symbol == "" || t.Timestamp == 0 {
		return nil, false
	}
	// The websocket payload's `t` is Unix milliseconds.
	ts := t.Timestamp * int64(time.Millisecond)
	return &pb.EquityTrade{
		Symbol:         t.Symbol,
		SipTimestampNs: ts,
		SequenceNumber: t.SequenceNumber,
		PriceBp:        bpValue(t.Price),
		Size:           int32(t.Size),
		ExchangeId:     t.Exchange,
		Conditions:     t.Conditions,
		Tape:           t.Tape,
	}, true
}
