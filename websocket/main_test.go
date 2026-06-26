package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	massivews "github.com/massive-com/client-go/v3/websocket"
	"github.com/massive-com/client-go/v3/websocket/models"
	"github.com/sirupsen/logrus"
)

func TestBuildRabbitURL(t *testing.T) {
	t.Parallel()

	rabbitURL, err := buildRabbitURL("rabbitmq:5672", "trading", "app", "secret")
	if err != nil {
		t.Fatalf("build rabbit url: %v", err)
	}

	if rabbitURL != "amqp://app:secret@rabbitmq:5672/trading" {
		t.Fatalf("unexpected rabbit url: %s", rabbitURL)
	}
}

func TestBuildRabbitURLEscapesVirtualHost(t *testing.T) {
	t.Parallel()

	rabbitURL, err := buildRabbitURL("amqp://rabbitmq:5672", "/tenant/prod", "app", "secret")
	if err != nil {
		t.Fatalf("build rabbit url: %v", err)
	}

	if rabbitURL != "amqp://app:secret@rabbitmq:5672/tenant/prod" {
		t.Fatalf("unexpected rabbit url: %s", rabbitURL)
	}
}

func TestLoadConfigRequiresRabbitEnvVars(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "test-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")

	_, err := loadConfig()
	if err == nil {
		t.Fatal("expected error for missing MQVirtualHost")
	}
	if err.Error() != "MQVirtualHost is required" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadConfigBuildsRabbitURLFromEnv(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "test-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.RabbitURL != "amqp://app:secret@rabbitmq:5672/analytics" {
		t.Fatalf("unexpected rabbit url: %s", cfg.RabbitURL)
	}
}

func TestLoadConfigRequiresMassiveAPIKey(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")

	_, err := loadConfig()
	if err == nil {
		t.Fatal("expected missing MASSIVE_API_KEY error")
	}
	if err.Error() != "MASSIVE_API_KEY is required" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadConfigPrefersUppercaseMassiveAPIKeyEnv(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "new-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.MassiveAPIKey != "new-key" {
		t.Fatalf("unexpected api key: %s", cfg.MassiveAPIKey)
	}
}

func TestLoadConfigReadsConfigFromParentDirectory(t *testing.T) {
	tmp := t.TempDir()
	packageDir := filepath.Join(tmp, "websocket")
	if err := os.Mkdir(packageDir, 0o755); err != nil {
		t.Fatalf("create package dir: %v", err)
	}

	content := []byte(`massive_api_key: key-from-file
massive_feed: real_time
test:
  stock_symbol: TSLA
  option_symbol: "Q.O:ORCL270617P00210000"
rabbitmq:
  host: rabbitmq:5672
  virtual_host: trading
  user: app
  pass: secret
`)
	if err := os.WriteFile(filepath.Join(tmp, "config.yaml"), content, 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	t.Setenv("MASSIVE_API_KEY", "")
	t.Setenv("MQHost", "")
	t.Setenv("MQVirtualHost", "")
	t.Setenv("MQUser", "")
	t.Setenv("MQPass", "")

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	t.Cleanup(func() {
		if chdirErr := os.Chdir(wd); chdirErr != nil {
			t.Fatalf("restore working directory: %v", chdirErr)
		}
	})
	if err := os.Chdir(packageDir); err != nil {
		t.Fatalf("change working directory: %v", err)
	}

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.TestStockSymbol != "TSLA" {
		t.Fatalf("unexpected stock symbol: %s", cfg.TestStockSymbol)
	}
	if cfg.TestOptionSymbol != "Q.O:ORCL270617P00210000" {
		t.Fatalf("unexpected option symbol: %s", cfg.TestOptionSymbol)
	}
}

func TestMergeConfigFileMergesValues(t *testing.T) {
	t.Parallel()

	path := t.TempDir() + "\\config.yaml"
	content := []byte(`massive_api_key: key-from-file
massive_feed: delayed
rabbitmq:
  host: rabbitmq:5672
  virtual_host: trading
  user: app
  pass: secret
broker:
  subscription_queue: q.subs
  publish_exchange: ex.market
  publish_workers: 4
  stock_shards: 2
  option_shards: 3
  max_sockets: 1
`)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	cfg := envConfig{
		SubscriptionQueue:  defaultSubscriptionQueue,
		PublishExchange:    defaultPublishExchange,
		PublishWorkerCount: defaultWorkerCount,
		StockShardCount:    defaultShardCount,
		OptionShardCount:   defaultShardCount,
		MaxSocketsStocks:   defaultMaxSocketsStocks,
		MaxSocketsOptions:  defaultMaxSocketsOptions,
	}

	if err := mergeConfigFile(&cfg, path); err != nil {
		t.Fatalf("merge config file: %v", err)
	}

	if cfg.MassiveAPIKey != "key-from-file" || cfg.MQHost != "rabbitmq:5672" || cfg.MQVirtualHost != "trading" || cfg.MQUser != "app" || cfg.MQPass != "secret" {
		t.Fatalf("unexpected merged connection config: %#v", cfg)
	}
	if cfg.SubscriptionQueue != "q.subs" || cfg.PublishExchange != "ex.market" {
		t.Fatalf("unexpected broker naming config: %#v", cfg)
	}
	if cfg.PublishWorkerCount != 4 || cfg.StockShardCount != 2 || cfg.OptionShardCount != 3 || cfg.MaxSocketsStocks != 1 || cfg.MaxSocketsOptions != 1 {
		t.Fatalf("unexpected broker numeric config: %#v", cfg)
	}
}

func TestLoadConfigDefaultsMaxSocketsByMarketToOne(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "new-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")
	t.Setenv("BROKER_MAX_SOCKETS", "")
	t.Setenv("BROKER_MAX_SOCKETS_STOCKS", "")
	t.Setenv("BROKER_MAX_SOCKETS_OPTIONS", "")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.MaxSocketsStocks != 1 || cfg.MaxSocketsOptions != 1 {
		t.Fatalf("unexpected max sockets: stocks=%d options=%d", cfg.MaxSocketsStocks, cfg.MaxSocketsOptions)
	}
}

func TestLoadConfigReadsMaxSocketsByMarketFromEnv(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "new-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")
	t.Setenv("BROKER_MAX_SOCKETS_STOCKS", "1")
	t.Setenv("BROKER_MAX_SOCKETS_OPTIONS", "2")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.MaxSocketsStocks != 1 || cfg.MaxSocketsOptions != 2 {
		t.Fatalf("unexpected max sockets: stocks=%d options=%d", cfg.MaxSocketsStocks, cfg.MaxSocketsOptions)
	}
}

func TestLoadConfigReadsLegacyMaxSocketsFromEnv(t *testing.T) {
	chdirTempDir(t)

	t.Setenv("MASSIVE_API_KEY", "new-key")
	t.Setenv("MQHost", "rabbitmq:5672")
	t.Setenv("MQVirtualHost", "analytics")
	t.Setenv("MQUser", "app")
	t.Setenv("MQPass", "secret")
	t.Setenv("BROKER_MAX_SOCKETS", "3")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.MaxSocketsStocks != 3 || cfg.MaxSocketsOptions != 3 {
		t.Fatalf("unexpected max sockets from legacy var: stocks=%d options=%d", cfg.MaxSocketsStocks, cfg.MaxSocketsOptions)
	}
}

func TestAllocateShardCountsRespectsMaxSockets(t *testing.T) {
	t.Parallel()

	stock, option := allocateShardCounts(8, 8, 1, 1)
	if stock != 1 || option != 1 {
		t.Fatalf("unexpected shard allocation: stock=%d option=%d", stock, option)
	}
}

func TestAllocateShardCountsFillsToMaxWhenCapacityExists(t *testing.T) {
	t.Parallel()

	stock, option := allocateShardCounts(8, 8, 1, 2)
	if stock != 1 || option != 2 {
		t.Fatalf("unexpected shard allocation total: stock=%d option=%d", stock, option)
	}
}

func TestParseSubscriptionRequest(t *testing.T) {
	t.Parallel()

	req, err := parseSubscriptionRequest([]byte(`{"market":"stocks","topic":"trades","symbol":"spy"}`))
	if err != nil {
		t.Fatalf("parse request: %v", err)
	}

	if req.Action != "subscribe" || req.Market != "stocks" || req.Topic != "trades" || req.Symbol != "SPY" {
		t.Fatalf("unexpected request: %#v", req)
	}
}

func TestParseSubscriptionRequestUnsubscribeAlias(t *testing.T) {
	t.Parallel()

	req, err := parseSubscriptionRequest([]byte(`{"action":"UNSUB","market":"stocks","topic":"quotes","symbol":"msft"}`))
	if err != nil {
		t.Fatalf("parse request: %v", err)
	}

	if req.Action != "unsub" || req.Market != "stocks" || req.Topic != "quotes" || req.Symbol != "MSFT" {
		t.Fatalf("unexpected request: %#v", req)
	}
}

func TestParseSubscriptionRequestRejectsUnknownMarket(t *testing.T) {
	t.Parallel()

	_, err := parseSubscriptionRequest([]byte(`{"market":"crypto","topic":"trades","symbol":"BTC"}`))
	if err == nil {
		t.Fatal("expected parse error for unsupported market")
	}
}

func TestParseSubscriptionRequestRejectsUnknownAction(t *testing.T) {
	t.Parallel()

	_, err := parseSubscriptionRequest([]byte(`{"action":"pause","market":"stocks","topic":"trades","symbol":"SPY"}`))
	if err == nil {
		t.Fatal("expected parse error for unsupported action")
	}
}

func TestMarketTopic(t *testing.T) {
	t.Parallel()

	topic, err := marketTopic(massivews.Options, "quotes")
	if err != nil {
		t.Fatalf("market topic failed: %v", err)
	}
	if topic != massivews.OptionsQuotes {
		t.Fatalf("unexpected topic: %v", topic)
	}
}

func TestEncodeMarketDataEquityTrade(t *testing.T) {
	t.Parallel()

	routingKey, symbol, payload, err := encodeMarketData(massivews.Stocks, models.EquityTrade{Symbol: "SPY"})
	if err != nil {
		t.Fatalf("encode market data: %v", err)
	}
	if routingKey != "stocks.trades.SPY" || symbol != "SPY" {
		t.Fatalf("unexpected encoded values: routing=%s symbol=%s", routingKey, symbol)
	}

	var decoded models.EquityTrade
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if decoded.Symbol != "SPY" {
		t.Fatalf("unexpected payload symbol: %s", decoded.Symbol)
	}
}

func TestRoutingFromRawOption(t *testing.T) {
	t.Parallel()

	routingKey, symbol, err := routingFromRaw(massivews.Options, []byte(`{"ev":"Q","sym":"O:SPY250117C00500000"}`))
	if err != nil {
		t.Fatalf("routing from raw failed: %v", err)
	}

	if routingKey != "options.q.O:SPY250117C00500000" {
		t.Fatalf("unexpected routing key: %s", routingKey)
	}
	if symbol != "O:SPY250117C00500000" {
		t.Fatalf("unexpected symbol: %s", symbol)
	}
}

func TestHashToIndexDeterministic(t *testing.T) {
	t.Parallel()

	first := hashToIndex("SPY", 32)
	second := hashToIndex("SPY", 32)
	if first != second {
		t.Fatalf("expected deterministic hash index, got %d and %d", first, second)
	}
}

func TestRouteSubscriptionReusesExistingAssignment(t *testing.T) {
	t.Parallel()

	stockShard := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: map[string]subscriptionRequest{"trades|SPY": {Market: "stocks", Topic: "trades", Symbol: "SPY"}}}
	optionShard := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest)}

	err := routeSubscription(subscriptionRequest{Market: "stocks", Topic: "trades", Symbol: "SPY"}, []*websocketShard{stockShard}, []*websocketShard{optionShard})
	if err != nil {
		t.Fatalf("route subscription: %v", err)
	}

	select {
	case <-stockShard.input:
		t.Fatal("expected no enqueue for already assigned subscription")
	default:
	}
}

func TestRouteSubscriptionUnsubscribeRemovesExistingAssignment(t *testing.T) {
	t.Parallel()

	stockShard := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: map[string]subscriptionRequest{"trades|SPY": {Action: "subscribe", Market: "stocks", Topic: "trades", Symbol: "SPY"}}}

	err := routeSubscription(subscriptionRequest{Action: "unsubscribe", Market: "stocks", Topic: "trades", Symbol: "SPY"}, []*websocketShard{stockShard}, nil)
	if err != nil {
		t.Fatalf("route subscription: %v", err)
	}

	if len(stockShard.subscriptions) != 0 {
		t.Fatalf("expected subscription to be removed, got %#v", stockShard.subscriptions)
	}

	select {
	case req := <-stockShard.input:
		if req.Action != "unsubscribe" {
			t.Fatalf("expected unsubscribe enqueue, got %#v", req)
		}
	default:
		t.Fatal("expected unsubscribe request to be enqueued")
	}
}

func TestRouteSubscriptionUnsubscribeMissingAssignmentNoop(t *testing.T) {
	t.Parallel()

	stockShard := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest)}

	err := routeSubscription(subscriptionRequest{Action: "unsub", Market: "stocks", Topic: "trades", Symbol: "SPY"}, []*websocketShard{stockShard}, nil)
	if err != nil {
		t.Fatalf("route subscription: %v", err)
	}

	select {
	case req := <-stockShard.input:
		t.Fatalf("expected no enqueue for missing assignment, got %#v", req)
	default:
	}
}

func TestRouteSubscriptionUsesNextShardWhenSocketLimitReached(t *testing.T) {
	t.Parallel()

	full := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest, maxSubscriptionsPerSocket)}
	for i := range maxSubscriptionsPerSocket {
		key := fmt.Sprintf("trades|SYM%d", i)
		full.subscriptions[key] = subscriptionRequest{Market: "stocks", Topic: "trades", Symbol: key}
	}
	available := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest)}

	err := routeSubscription(subscriptionRequest{Market: "stocks", Topic: "quotes", Symbol: "TSLA"}, []*websocketShard{full, available}, nil)
	if err != nil {
		t.Fatalf("route subscription: %v", err)
	}

	if _, ok := available.subscriptions["quotes|TSLA"]; !ok {
		t.Fatal("expected subscription to be assigned to available shard")
	}
}

func TestRouteSubscriptionFailsWhenAllShardsAtCapacity(t *testing.T) {
	t.Parallel()

	shardA := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest, maxSubscriptionsPerSocket)}
	shardB := &websocketShard{input: make(chan subscriptionRequest, 1), subscriptions: make(map[string]subscriptionRequest, maxSubscriptionsPerSocket)}
	for i := range maxSubscriptionsPerSocket {
		keyA := fmt.Sprintf("trades|A%d", i)
		keyB := fmt.Sprintf("trades|B%d", i)
		shardA.subscriptions[keyA] = subscriptionRequest{Market: "stocks", Topic: "trades", Symbol: keyA}
		shardB.subscriptions[keyB] = subscriptionRequest{Market: "stocks", Topic: "trades", Symbol: keyB}
	}

	err := routeSubscription(subscriptionRequest{Market: "stocks", Topic: "trades", Symbol: "NFLX"}, []*websocketShard{shardA, shardB}, nil)
	if err == nil {
		t.Fatal("expected capacity error")
	}
	if !errors.Is(err, errNoWebsocketCapacity) {
		t.Fatalf("expected websocket capacity error, got: %v", err)
	}
}

func TestBuildRabbitManagementURLFromMQHost(t *testing.T) {
	t.Parallel()

	managementURL, err := buildRabbitManagementURL("rabbitmq:5672", "")
	if err != nil {
		t.Fatalf("build management url: %v", err)
	}
	if managementURL != "http://rabbitmq:15672" {
		t.Fatalf("unexpected management url: %s", managementURL)
	}
}

func TestTopicMatchWildcards(t *testing.T) {
	t.Parallel()

	if !topicMatch("stocks.trades.*", "stocks.trades.SPY") {
		t.Fatal("expected single-word wildcard to match")
	}
	if !topicMatch("stocks.#", "stocks.trades.SPY") {
		t.Fatal("expected multi-word wildcard to match")
	}
	if topicMatch("options.quotes.*", "stocks.quotes.SPY") {
		t.Fatal("expected different market not to match")
	}
}

func TestSubscriptionRoutingKeyCanonicalizesAggTopics(t *testing.T) {
	t.Parallel()

	routingKey := subscriptionRoutingKey(subscriptionRequest{Market: "stocks", Topic: "minute_aggregates", Symbol: "SPY"})
	if routingKey != "stocks.min_aggs.SPY" {
		t.Fatalf("unexpected routing key: %s", routingKey)
	}
}

func TestLiveMassiveConnectionStocksAndOptions(t *testing.T) {
	if strings.TrimSpace(os.Getenv("MQHost")) == "" {
		t.Setenv("MQHost", "localhost:5672")
	}
	if strings.TrimSpace(os.Getenv("MQVirtualHost")) == "" {
		t.Setenv("MQVirtualHost", "dev")
	}
	if strings.TrimSpace(os.Getenv("MQUser")) == "" {
		t.Setenv("MQUser", "guest")
	}
	if strings.TrimSpace(os.Getenv("MQPass")) == "" {
		t.Setenv("MQPass", "guest")
	}

	cfg, err := loadConfig()
	if err != nil {
		t.Skipf("config not ready for live test: %v", err)
	}

	apiKey := strings.TrimSpace(cfg.MassiveAPIKey)
	if apiKey == "" {
		t.Skip("set massive_api_key in config.local.yaml or MASSIVE_API_KEY")
	}

	stockSymbol := strings.ToUpper(strings.TrimSpace(cfg.TestStockSymbol))
	if stockSymbol == "" {
		stockSymbol = "SPY"
	}

	optionSymbol := strings.ToUpper(strings.TrimSpace(cfg.TestOptionSymbol))
	if optionSymbol == "" {
		t.Skip("set test.option_symbol in config.local.yaml (or MASSIVE_TEST_OPTION_SYMBOL)")
	}

	feed := cfg.MassiveFeed

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	stockClient := newTestClient(t, apiKey, feed, massivews.Stocks)
	defer stockClient.Close()
	optionClient := newTestClient(t, apiKey, feed, massivews.Options)
	defer optionClient.Close()

	if err := stockClient.Subscribe(massivews.StocksTrades, stockSymbol); err != nil {
		t.Fatalf("subscribe stock trades %s: %v", stockSymbol, err)
	}
	if err := optionClient.Subscribe(massivews.OptionsTrades, optionSymbol); err != nil {
		t.Fatalf("subscribe option trades %s: %v", optionSymbol, err)
	}

	waitForSymbolEvent(t, ctx, stockClient, massivews.Stocks, stockSymbol)
	waitForSymbolEvent(t, ctx, optionClient, massivews.Options, optionSymbol)
}

func newTestClient(t *testing.T, apiKey string, feed massivews.Feed, market massivews.Market) *massivews.Client {
	t.Helper()

	client, err := massivews.New(massivews.Config{APIKey: apiKey, Feed: massivews.RealTime, Market: market, Log: logrus.New()})
	if err != nil {
		t.Fatalf("create %s client: %v", market, err)
	}
	if err := client.Connect(); err != nil {
		t.Fatalf("connect %s client: %v", market, err)
	}

	return client
}

func waitForSymbolEvent(t *testing.T, ctx context.Context, client *massivews.Client, market massivews.Market, symbol string) {
	t.Helper()

	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s event on %s", symbol, market)
		case err := <-client.Error():
			if err != nil {
				t.Fatalf("%s websocket error: %v", market, err)
			}
		case output, ok := <-client.Output():
			if !ok {
				t.Fatalf("%s websocket output channel closed", market)
			}

			_, gotSymbol, _, err := encodeMarketData(market, output)
			if err != nil {
				continue
			}
			if gotSymbol == symbol {
				return
			}
		}
	}
}

func chdirTempDir(t *testing.T) {
	t.Helper()
	tempDir := t.TempDir()

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	t.Cleanup(func() {
		if chdirErr := os.Chdir(wd); chdirErr != nil {
			t.Fatalf("restore working directory: %v", chdirErr)
		}
	})

	if err := os.Chdir(tempDir); err != nil {
		t.Fatalf("change working directory: %v", err)
	}
}
