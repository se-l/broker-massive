package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	massivews "github.com/massive-com/client-go/v3/websocket"
	"github.com/massive-com/client-go/v3/websocket/models"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

const (
	defaultSubscriptionQueue  = "massive.subscriptions"
	defaultPublishExchange    = "massive.marketdata"
	defaultWorkerCount        = 32
	defaultShardCount         = 8
	defaultMaxSocketsStocks   = 1
	defaultMaxSocketsOptions  = 2
	maxSubscriptionsPerSocket = 1000
	reconcileInterval         = time.Minute
	consumerStaleTTL          = time.Minute
	rabbitManagementTimeout   = 10 * time.Second
)

var errNoWebsocketCapacity = errors.New("no websocket capacity available")

type envConfig struct {
	MassiveAPIKey       string
	MassiveFeed         massivews.Feed
	TestStockSymbol     string
	TestOptionSymbol    string
	MQHost              string
	MQVirtualHost       string
	MQUser              string
	MQPass              string
	RabbitURL           string
	RabbitManagementURL string
	SubscriptionQueue   string
	PublishExchange     string
	PublishWorkerCount  int
	StockShardCount     int
	OptionShardCount    int
	MaxSocketsStocks    int
	MaxSocketsOptions   int
}

type fileConfig struct {
	MassiveAPIKey string `yaml:"massive_api_key"`
	MassiveFeed   string `yaml:"massive_feed"`
	Test          struct {
		StockSymbol  string `yaml:"stock_symbol"`
		OptionSymbol string `yaml:"option_symbol"`
	} `yaml:"test"`
	RabbitMQ struct {
		Host        string `yaml:"host"`
		VirtualHost string `yaml:"virtual_host"`
		User        string `yaml:"user"`
		Pass        string `yaml:"pass"`
	} `yaml:"rabbitmq"`
	Broker struct {
		SubscriptionQueue   string `yaml:"subscription_queue"`
		PublishExchange     string `yaml:"publish_exchange"`
		RabbitManagementURL string `yaml:"rabbit_management_url"`
		PublishWorkerCount  int    `yaml:"publish_workers"`
		StockShardCount     int    `yaml:"stock_shards"`
		OptionShardCount    int    `yaml:"option_shards"`
		MaxSockets          int    `yaml:"max_sockets"`
		MaxSocketsStocks    int    `yaml:"max_sockets_stocks"`
		MaxSocketsOptions   int    `yaml:"max_sockets_options"`
	} `yaml:"broker"`
}

type subscriptionRequest struct {
	Action string `json:"action"`
	Market string `json:"market"`
	Topic  string `json:"topic"`
	Symbol string `json:"symbol"`
}

type publishMessage struct {
	RoutingKey string
	Body       []byte
	Symbol     string
}

type websocketShard struct {
	market        massivews.Market
	uri           string
	newClient     func() (*massivews.Client, error)
	input         chan subscriptionRequest
	mu            sync.Mutex
	subscriptions map[string]subscriptionRequest
	state         map[string]subscriptionState
	metrics       shardMetrics
}

type subscriptionState struct {
	active            bool
	lastConsumerSeen  time.Time
	lastRepairAttempt time.Time
}

type shardMetrics struct {
	repairAttempts   uint64
	repairSuccess    uint64
	repairFailed     uint64
	repairNoCapacity uint64
	gcUnsubscribed   uint64
	gcSkipped        uint64
}

type consumerLivenessCache struct {
	mu          sync.RWMutex
	routingKeys []string
	updatedAt   time.Time
}

func (c *consumerLivenessCache) replace(keys []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.routingKeys = append(c.routingKeys[:0], keys...)
	c.updatedAt = time.Now().UTC()
}

func (c *consumerLivenessCache) hasConsumer(routingKey string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, binding := range c.routingKeys {
		if topicMatch(binding, routingKey) {
			return true
		}
	}
	return false
}

func main() {
	logger := logrus.New()
	logger.SetLevel(logrus.InfoLevel)
	logger.SetFormatter(&logrus.JSONFormatter{})

	cfg, err := loadConfig()
	if err != nil {
		logger.WithError(err).Fatal("load config")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.WithError(err).Fatal("broker terminated")
	}
}

func run(ctx context.Context, cfg envConfig, logger *logrus.Logger) error {
	rabbitConn, err := amqp.DialConfig(cfg.RabbitURL, amqp.Config{Properties: amqp.Table{"connection_name": "Broker-Massive"}})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	defer func() {
		_ = rabbitConn.Close()
	}()

	consumerChannel, err := rabbitConn.Channel()
	if err != nil {
		return fmt.Errorf("open rabbitmq consumer channel: %w", err)
	}
	defer func() {
		_ = consumerChannel.Close()
	}()

	if err := consumerChannel.ExchangeDeclare(cfg.PublishExchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare publish exchange: %w", err)
	}

	_, err = consumerChannel.QueueDeclare(cfg.SubscriptionQueue, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("declare subscription queue: %w", err)
	}

	deliveries, err := consumerChannel.Consume(cfg.SubscriptionQueue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume subscriptions: %w", err)
	}

	workers, err := startPublishWorkers(ctx, rabbitConn, cfg, logger)
	if err != nil {
		return err
	}

	liveness := &consumerLivenessCache{}
	startConsumerLivenessPolling(ctx, cfg, logger, liveness)

	stockShardCount, optionShardCount := allocateShardCounts(cfg.StockShardCount, cfg.OptionShardCount, cfg.MaxSocketsStocks, cfg.MaxSocketsOptions)
	logger.WithFields(logrus.Fields{
		"stockShards":  stockShardCount,
		"optionShards": optionShardCount,
		"maxStocks":    cfg.MaxSocketsStocks,
		"maxOptions":   cfg.MaxSocketsOptions,
	}).Info("websocket shard allocation")

	stockShards, err := startShards(ctx, cfg, logger, massivews.Stocks, stockShardCount, workers, liveness.hasConsumer)
	if err != nil {
		return err
	}
	optionShards, err := startShards(ctx, cfg, logger, massivews.Options, optionShardCount, workers, liveness.hasConsumer)
	if err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("subscription channel closed")
			}

			req, err := parseSubscriptionRequest(delivery.Body)
			if err != nil {
				logger.WithError(err).WithField("body", string(delivery.Body)).Error("invalid subscription request")
				_ = delivery.Nack(false, false)
				continue
			}

			if err := routeSubscription(req, stockShards, optionShards); err != nil {
				if errors.Is(err, errNoWebsocketCapacity) {
					logger.WithError(err).WithField("request", req).Warn("route subscription")
					_ = delivery.Nack(false, false)
					continue
				}

				logger.WithError(err).WithField("request", req).Error("route subscription")
				_ = delivery.Nack(false, false)
				continue
			}

			if err := delivery.Ack(false); err != nil {
				logger.WithError(err).Warn("ack subscription")
			}
		}
	}
}

func loadConfig() (envConfig, error) {
	cfg := envConfig{
		MassiveAPIKey:       "",
		MassiveFeed:         massivews.RealTime,
		MQHost:              "",
		MQVirtualHost:       "",
		MQUser:              "",
		MQPass:              "",
		RabbitURL:           "",
		RabbitManagementURL: "",
		SubscriptionQueue:   getOrDefault("BROKER_SUBSCRIPTION_QUEUE", defaultSubscriptionQueue),
		PublishExchange:     getOrDefault("BROKER_PUBLISH_EXCHANGE", defaultPublishExchange),
		PublishWorkerCount:  intFromEnv("BROKER_PUBLISH_WORKERS", defaultWorkerCount),
		StockShardCount:     intFromEnv("BROKER_STOCK_SHARDS", defaultShardCount),
		OptionShardCount:    intFromEnv("BROKER_OPTION_SHARDS", defaultShardCount),
		MaxSocketsStocks:    intFromEnv("BROKER_MAX_SOCKETS_STOCKS", defaultMaxSocketsStocks),
		MaxSocketsOptions:   intFromEnv("BROKER_MAX_SOCKETS_OPTIONS", defaultMaxSocketsOptions),
		TestStockSymbol:     "SPY",
		TestOptionSymbol:    "",
	}

	if err := mergeConfigFiles(
		&cfg,
		"config.yaml",
		filepath.Join("..", "config.yaml"),
		"config.local.yaml",
		filepath.Join("..", "config.local.yaml"),
	); err != nil {
		return envConfig{}, err
	}

	if value := strings.TrimSpace(os.Getenv("MASSIVE_API_KEY")); value != "" {
		cfg.MassiveAPIKey = value
	}
	if feed := strings.TrimSpace(os.Getenv("MASSIVE_FEED")); feed != "" {
		cfg.MassiveFeed = massivews.Feed(feed)
	}
	cfg.MQHost = stringFromEnvOr("MQHost", cfg.MQHost)
	cfg.MQVirtualHost = stringFromEnvOr("MQVirtualHost", cfg.MQVirtualHost)
	cfg.MQUser = stringFromEnvOr("MQUser", cfg.MQUser)
	cfg.MQPass = stringFromEnvOr("MQPass", cfg.MQPass)
	cfg.SubscriptionQueue = stringFromEnvOr("BROKER_SUBSCRIPTION_QUEUE", cfg.SubscriptionQueue)
	cfg.PublishExchange = stringFromEnvOr("BROKER_PUBLISH_EXCHANGE", cfg.PublishExchange)
	cfg.PublishWorkerCount = intFromEnvOr("BROKER_PUBLISH_WORKERS", cfg.PublishWorkerCount)
	cfg.StockShardCount = intFromEnvOr("BROKER_STOCK_SHARDS", cfg.StockShardCount)
	cfg.OptionShardCount = intFromEnvOr("BROKER_OPTION_SHARDS", cfg.OptionShardCount)
	cfg.MaxSocketsStocks = intFromEnvOr("BROKER_MAX_SOCKETS_STOCKS", cfg.MaxSocketsStocks)
	cfg.MaxSocketsOptions = intFromEnvOr("BROKER_MAX_SOCKETS_OPTIONS", cfg.MaxSocketsOptions)
	if maxSockets := intFromEnvOr("BROKER_MAX_SOCKETS", 0); maxSockets > 0 {
		cfg.MaxSocketsStocks = maxSockets
		cfg.MaxSocketsOptions = maxSockets
	}
	cfg.RabbitManagementURL = stringFromEnvOr("BROKER_RABBITMQ_MGMT_URL", cfg.RabbitManagementURL)

	rabbitURL, err := buildRabbitURL(cfg.MQHost, cfg.MQVirtualHost, cfg.MQUser, cfg.MQPass)
	if err != nil {
		return envConfig{}, err
	}
	cfg.RabbitURL = rabbitURL

	rabbitManagementURL, err := buildRabbitManagementURL(cfg.MQHost, cfg.RabbitManagementURL)
	if err != nil {
		return envConfig{}, err
	}
	cfg.RabbitManagementURL = rabbitManagementURL

	if cfg.MassiveAPIKey == "" {
		return envConfig{}, errors.New("MASSIVE_API_KEY is required")
	}
	if cfg.PublishWorkerCount < 1 || cfg.StockShardCount < 1 || cfg.OptionShardCount < 1 || cfg.MaxSocketsStocks < 1 || cfg.MaxSocketsOptions < 1 {
		return envConfig{}, errors.New("worker, shard, and max socket counts must be >= 1")
	}

	return cfg, nil
}

func mergeConfigFile(cfg *envConfig, path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read config file %s: %w", path, err)
	}

	var fromFile fileConfig
	if err := yaml.Unmarshal(content, &fromFile); err != nil {
		return fmt.Errorf("parse config file %s: %w", path, err)
	}

	if value := strings.TrimSpace(fromFile.MassiveAPIKey); value != "" {
		cfg.MassiveAPIKey = value
	}
	if value := strings.TrimSpace(fromFile.MassiveFeed); value != "" {
		cfg.MassiveFeed = massivews.Feed(value)
	}
	if value := strings.TrimSpace(fromFile.Broker.SubscriptionQueue); value != "" {
		cfg.SubscriptionQueue = value
	}
	if value := strings.TrimSpace(fromFile.Broker.PublishExchange); value != "" {
		cfg.PublishExchange = value
	}
	if value := strings.TrimSpace(fromFile.Broker.RabbitManagementURL); value != "" {
		cfg.RabbitManagementURL = value
	}
	if fromFile.Broker.PublishWorkerCount > 0 {
		cfg.PublishWorkerCount = fromFile.Broker.PublishWorkerCount
	}
	if fromFile.Broker.StockShardCount > 0 {
		cfg.StockShardCount = fromFile.Broker.StockShardCount
	}
	if fromFile.Broker.OptionShardCount > 0 {
		cfg.OptionShardCount = fromFile.Broker.OptionShardCount
	}
	if fromFile.Broker.MaxSocketsStocks > 0 {
		cfg.MaxSocketsStocks = fromFile.Broker.MaxSocketsStocks
	}
	if fromFile.Broker.MaxSocketsOptions > 0 {
		cfg.MaxSocketsOptions = fromFile.Broker.MaxSocketsOptions
	}
	if fromFile.Broker.MaxSockets > 0 {
		cfg.MaxSocketsStocks = fromFile.Broker.MaxSockets
		cfg.MaxSocketsOptions = fromFile.Broker.MaxSockets
	}

	if value := strings.TrimSpace(fromFile.RabbitMQ.Host); value != "" {
		cfg.MQHost = value
	}
	if value := strings.TrimSpace(fromFile.RabbitMQ.VirtualHost); value != "" {
		cfg.MQVirtualHost = value
	}
	if value := strings.TrimSpace(fromFile.RabbitMQ.User); value != "" {
		cfg.MQUser = value
	}
	if value := strings.TrimSpace(fromFile.RabbitMQ.Pass); value != "" {
		cfg.MQPass = value
	}
	if value := strings.ToUpper(strings.TrimSpace(fromFile.Test.StockSymbol)); value != "" {
		cfg.TestStockSymbol = value
	}
	if value := strings.ToUpper(strings.TrimSpace(fromFile.Test.OptionSymbol)); value != "" {
		cfg.TestOptionSymbol = value
	}

	return nil
}

func mergeConfigFiles(cfg *envConfig, paths ...string) error {
	seen := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		clean := filepath.Clean(path)
		if _, ok := seen[clean]; ok {
			continue
		}
		seen[clean] = struct{}{}
		if err := mergeConfigFile(cfg, clean); err != nil {
			return err
		}
	}

	return nil
}

func buildRabbitURL(host, virtualHost, user, pass string) (string, error) {
	if host == "" {
		return "", errors.New("MQHost is required")
	}
	if virtualHost == "" {
		return "", errors.New("MQVirtualHost is required")
	}
	if user == "" {
		return "", errors.New("MQUser is required")
	}
	if pass == "" {
		return "", errors.New("MQPass is required")
	}

	base := host
	if !strings.Contains(base, "://") {
		base = "amqp://" + base
	}

	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("parse MQHost: %w", err)
	}
	if u.Host == "" {
		return "", errors.New("MQHost is invalid")
	}

	u.User = url.UserPassword(user, pass)
	vhost := strings.TrimPrefix(virtualHost, "/")
	u.Path = "/" + vhost

	return u.String(), nil
}

func buildRabbitManagementURL(host, configured string) (string, error) {
	if value := strings.TrimSpace(configured); value != "" {
		parsed, err := url.Parse(value)
		if err != nil {
			return "", fmt.Errorf("parse BROKER_RABBITMQ_MGMT_URL: %w", err)
		}
		if parsed.Scheme == "" || parsed.Host == "" {
			return "", errors.New("BROKER_RABBITMQ_MGMT_URL must include scheme and host")
		}
		return strings.TrimSuffix(parsed.String(), "/"), nil
	}

	base := host
	if !strings.Contains(base, "://") {
		base = "amqp://" + base
	}
	parsed, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("parse MQHost for management url: %w", err)
	}
	hostName, _, splitErr := net.SplitHostPort(parsed.Host)
	if splitErr == nil {
		parsed.Host = net.JoinHostPort(hostName, "15672")
	} else if strings.Contains(splitErr.Error(), "missing port in address") {
		parsed.Host = net.JoinHostPort(parsed.Host, "15672")
	} else {
		return "", fmt.Errorf("parse MQHost host: %w", splitErr)
	}
	parsed.Scheme = "http"
	parsed.Path = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""

	return strings.TrimSuffix(parsed.String(), "/"), nil
}

func getOrDefault(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func stringFromEnvOr(key, current string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return current
	}
	return value
}

func intFromEnvOr(key string, current int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return current
	}
	var parsed int
	if _, err := fmt.Sscanf(value, "%d", &parsed); err != nil {
		return current
	}
	if parsed < 1 {
		return current
	}
	return parsed
}

func intFromEnv(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	var parsed int
	if _, err := fmt.Sscanf(value, "%d", &parsed); err != nil {
		return fallback
	}
	if parsed < 1 {
		return fallback
	}
	return parsed
}

func startPublishWorkers(ctx context.Context, conn *amqp.Connection, cfg envConfig, logger *logrus.Logger) ([]chan publishMessage, error) {
	workers := make([]chan publishMessage, cfg.PublishWorkerCount)
	for i := range cfg.PublishWorkerCount {
		workerChannel, err := conn.Channel()
		if err != nil {
			return nil, fmt.Errorf("open publish channel %d: %w", i, err)
		}

		input := make(chan publishMessage, 1024)
		workers[i] = input

		go func(workerID int, ch *amqp.Channel, jobs <-chan publishMessage) {
			defer func() {
				_ = ch.Close()
			}()
			for {
				select {
				case <-ctx.Done():
					return
				case msg, ok := <-jobs:
					if !ok {
						return
					}
					publishErr := ch.PublishWithContext(ctx, cfg.PublishExchange, msg.RoutingKey, false, false, amqp.Publishing{
						ContentType: "application/json",
						Body:        msg.Body,
						Timestamp:   time.Now().UTC(),
					})
					if publishErr != nil {
						logger.WithError(publishErr).WithField("worker", workerID).WithField("routingKey", msg.RoutingKey).Error("publish market data")
					}
				}
			}
		}(i, workerChannel, input)
	}

	go func() {
		<-ctx.Done()
		for _, worker := range workers {
			close(worker)
		}
	}()

	return workers, nil
}

func startShards(ctx context.Context, cfg envConfig, logger *logrus.Logger, market massivews.Market, shardCount int, workers []chan publishMessage, hasConsumer func(string) bool) ([]*websocketShard, error) {
	if shardCount == 0 {
		return nil, nil
	}

	shards := make([]*websocketShard, 0, shardCount)
	for range shardCount {
		uri := websocketURI(cfg.MassiveFeed, market)
		shard := &websocketShard{
			market: market,
			uri:    uri,
			newClient: func() (*massivews.Client, error) {
				return massivews.New(massivews.Config{APIKey: cfg.MassiveAPIKey, Feed: cfg.MassiveFeed, Market: market, Log: logger})
			},
			input:         make(chan subscriptionRequest, 2048),
			subscriptions: make(map[string]subscriptionRequest),
			state:         make(map[string]subscriptionState),
		}
		shards = append(shards, shard)

		go runShard(ctx, logger, shard, workers, hasConsumer)
	}

	return shards, nil
}

func allocateShardCounts(stockRequested, optionRequested, maxStockSockets, maxOptionSockets int) (int, int) {
	return min(stockRequested, maxStockSockets), min(optionRequested, maxOptionSockets)
}

func runShard(ctx context.Context, logger *logrus.Logger, shard *websocketShard, workers []chan publishMessage, hasConsumer func(string) bool) {
	client, err := shard.newClient()
	if err != nil {
		logger.WithError(err).WithField("market", shard.market).Error("create websocket client")
		return
	}
	if err := client.Connect(); err != nil {
		logger.WithError(err).WithField("market", shard.market).WithField("uri", shard.uri).Errorf("connect websocket client (uri=%s)", shard.uri)
		client.Close()
		return
	}

	for _, req := range shard.subscriptionSnapshot() {
		topic, topicErr := marketTopic(shard.market, req.Topic)
		if topicErr != nil {
			logger.WithError(topicErr).WithField("request", req).Warn("unsupported topic while resubscribing")
			continue
		}
		if subscribeErr := client.Subscribe(topic, req.Symbol); subscribeErr != nil {
			logger.WithError(subscribeErr).WithField("request", req).Warn("resubscribe symbol")
			shard.markInactive(req.Topic + "|" + req.Symbol)
			continue
		}
		shard.markActive(req.Topic + "|" + req.Symbol)
	}

	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			client.Close()
			return
		case err := <-client.Error():
			if err != nil {
				logger.WithError(err).WithField("market", shard.market).Error("websocket client error")
				shard.markAllInactive()
			}
		case req := <-shard.input:
			topic, topicErr := marketTopic(shard.market, req.Topic)
			if topicErr != nil {
				logger.WithError(topicErr).WithField("request", req).Warn("unsupported topic")
				continue
			}
			switch req.Action {
			case "unsubscribe", "unsub":
				if unsubscribeErr := client.Unsubscribe(topic, req.Symbol); unsubscribeErr != nil {
					logger.WithError(unsubscribeErr).WithField("request", req).Error("unsubscribe symbol")
					shard.markActive(req.Topic + "|" + req.Symbol)
					continue
				}
				shard.deleteState(req.Topic + "|" + req.Symbol)
			default:
				if subscribeErr := client.Subscribe(topic, req.Symbol); subscribeErr != nil {
					logger.WithError(subscribeErr).WithField("request", req).Error("subscribe symbol")
					shard.markInactive(req.Topic + "|" + req.Symbol)
					continue
				}
				shard.markActive(req.Topic + "|" + req.Symbol)
			}
		case <-ticker.C:
			reconcileShard(ctx, logger, shard, client, hasConsumer)
		case output, ok := <-client.Output():
			if !ok {
				client.Close()
				return
			}

			routingKey, symbol, payload, encodeErr := encodeMarketData(shard.market, output)
			if encodeErr != nil {
				continue
			}

			worker := workers[hashToIndex(symbol, len(workers))]
			worker <- publishMessage{RoutingKey: routingKey, Body: payload, Symbol: symbol}
		}
	}
}

func websocketURI(feed massivews.Feed, market massivews.Market) string {
	parsed, err := url.Parse(string(feed))
	if err != nil {
		return ""
	}
	parsed.Path = strings.Join([]string{parsed.Path, string(market)}, "/")
	return parsed.String()
}

func (s *websocketShard) subscriptionSnapshot() []subscriptionRequest {
	s.mu.Lock()
	defer s.mu.Unlock()

	snapshot := make([]subscriptionRequest, 0, len(s.subscriptions))
	for _, req := range s.subscriptions {
		snapshot = append(snapshot, req)
	}

	return snapshot
}

func (s *websocketShard) markActive(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.state[key]
	state.active = true
	state.lastConsumerSeen = time.Now().UTC()
	s.state[key] = state
}

func (s *websocketShard) markInactive(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.state[key]
	state.active = false
	s.state[key] = state
}

func (s *websocketShard) markAllInactive() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, state := range s.state {
		state.active = false
		s.state[key] = state
	}
}

func (s *websocketShard) deleteState(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.state, key)
}

func reconcileShard(ctx context.Context, logger *logrus.Logger, shard *websocketShard, client *massivews.Client, hasConsumer func(string) bool) {
	now := time.Now().UTC()
	shard.mu.Lock()
	type shardEntry struct {
		key   string
		req   subscriptionRequest
		state subscriptionState
	}
	entries := make([]shardEntry, 0, len(shard.subscriptions))
	for key, req := range shard.subscriptions {
		entries = append(entries, shardEntry{key: key, req: req, state: shard.state[key]})
	}
	shard.mu.Unlock()

	desiredCount := len(entries)
	activeCount := 0
	repairAttempts := 0
	repairSuccess := 0
	repairFailures := 0
	gcUnsubscribed := 0

	for _, entry := range entries {
		routingKey := subscriptionRoutingKey(entry.req)
		if routingKey != "" && hasConsumer(routingKey) {
			shard.mu.Lock()
			state := shard.state[entry.key]
			state.lastConsumerSeen = now
			shard.state[entry.key] = state
			shard.mu.Unlock()
		} else if !entry.state.lastConsumerSeen.IsZero() && now.Sub(entry.state.lastConsumerSeen) >= consumerStaleTTL {
			topic, topicErr := marketTopic(shard.market, entry.req.Topic)
			if topicErr != nil {
				logger.WithError(topicErr).WithField("request", entry.req).Warn("reconcile skip unsupported topic")
				continue
			}
			if err := client.Unsubscribe(topic, entry.req.Symbol); err != nil {
				logger.WithError(err).WithField("request", entry.req).Warn("reconcile ttl unsubscribe failed")
				continue
			}
			shard.mu.Lock()
			delete(shard.subscriptions, entry.key)
			delete(shard.state, entry.key)
			shard.metrics.gcUnsubscribed++
			shard.mu.Unlock()
			gcUnsubscribed++
			continue
		}

		if entry.state.active {
			activeCount++
			continue
		}

		repairAttempts++
		topic, topicErr := marketTopic(shard.market, entry.req.Topic)
		if topicErr != nil {
			logger.WithError(topicErr).WithField("request", entry.req).Warn("reconcile skip unsupported topic")
			repairFailures++
			continue
		}
		if err := client.Subscribe(topic, entry.req.Symbol); err != nil {
			logger.WithError(err).WithField("request", entry.req).Warn("reconcile resubscribe failed")
			shard.mu.Lock()
			state := shard.state[entry.key]
			state.lastRepairAttempt = now
			shard.state[entry.key] = state
			shard.metrics.repairFailed++
			shard.mu.Unlock()
			repairFailures++
			continue
		}
		shard.mu.Lock()
		state := shard.state[entry.key]
		state.active = true
		state.lastRepairAttempt = now
		shard.state[entry.key] = state
		shard.metrics.repairSuccess++
		shard.mu.Unlock()
		repairSuccess++
		activeCount++
	}

	if repairAttempts > 0 || gcUnsubscribed > 0 || desiredCount != activeCount {
		logger.WithFields(logrus.Fields{
			"market":         shard.market,
			"desired":        desiredCount,
			"active":         activeCount,
			"repairAttempts": repairAttempts,
			"repairSuccess":  repairSuccess,
			"repairFailed":   repairFailures,
			"gcUnsubscribed": gcUnsubscribed,
		}).Info("shard reconciliation")
	}

	_ = ctx
}

func startConsumerLivenessPolling(ctx context.Context, cfg envConfig, logger *logrus.Logger, cache *consumerLivenessCache) {
	poll := func() {
		keys, err := fetchLiveBindingKeys(ctx, cfg)
		if err != nil {
			logger.WithError(err).WithField("managementURL", cfg.RabbitManagementURL).Warn("refresh rabbitmq consumer liveness")
			return
		}
		cache.replace(keys)
		logger.WithFields(logrus.Fields{"keys": len(keys)}).Info("refreshed rabbitmq consumer liveness")
	}

	poll()
	go func() {
		ticker := time.NewTicker(reconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				poll()
			}
		}
	}()
}

func fetchLiveBindingKeys(ctx context.Context, cfg envConfig) ([]string, error) {
	requestCtx, cancel := context.WithTimeout(ctx, rabbitManagementTimeout)
	defer cancel()

	type rabbitQueue struct {
		Name      string `json:"name"`
		Consumers int    `json:"consumers"`
	}
	type rabbitBinding struct {
		Source          string `json:"source"`
		Destination     string `json:"destination"`
		DestinationType string `json:"destination_type"`
		RoutingKey      string `json:"routing_key"`
	}

	vhost := url.PathEscape(strings.TrimPrefix(cfg.MQVirtualHost, "/"))
	queuesURL := fmt.Sprintf("%s/api/queues/%s", cfg.RabbitManagementURL, vhost)
	bindingsURL := fmt.Sprintf("%s/api/exchanges/%s/%s/bindings/source", cfg.RabbitManagementURL, vhost, url.PathEscape(cfg.PublishExchange))

	activeQueues := make(map[string]struct{})
	var queues []rabbitQueue
	if err := rabbitManagementGet(requestCtx, queuesURL, cfg.MQUser, cfg.MQPass, &queues); err != nil {
		return nil, err
	}
	for _, queue := range queues {
		if queue.Consumers > 0 {
			activeQueues[queue.Name] = struct{}{}
		}
	}

	var bindings []rabbitBinding
	if err := rabbitManagementGet(requestCtx, bindingsURL, cfg.MQUser, cfg.MQPass, &bindings); err != nil {
		return nil, err
	}

	keys := make([]string, 0, len(bindings))
	seen := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		if binding.Source != cfg.PublishExchange || binding.DestinationType != "queue" {
			continue
		}
		if _, ok := activeQueues[binding.Destination]; !ok {
			continue
		}
		if _, exists := seen[binding.RoutingKey]; exists {
			continue
		}
		seen[binding.RoutingKey] = struct{}{}
		keys = append(keys, binding.RoutingKey)
	}

	return keys, nil
}

func rabbitManagementGet(ctx context.Context, endpoint, user, pass string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("new request %s: %w", endpoint, err)
	}
	req.SetBasicAuth(user, pass)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("request %s: %w", endpoint, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("management api status %d for %s: %s", resp.StatusCode, endpoint, strings.TrimSpace(string(body)))
	}

	if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
		return fmt.Errorf("decode management response %s: %w", endpoint, err)
	}

	return nil
}

func subscriptionRoutingKey(req subscriptionRequest) string {
	topic := strings.ToLower(req.Topic)
	if topic == "min-aggs" || topic == "minute_aggregates" {
		topic = "min_aggs"
	}
	if topic == "sec-aggs" || topic == "second_aggregates" {
		topic = "sec_aggs"
	}
	return req.Market + "." + topic + "." + req.Symbol
}

func topicMatch(bindingKey, routingKey string) bool {
	bindingParts := strings.Split(bindingKey, ".")
	routingParts := strings.Split(routingKey, ".")
	return matchTopicParts(bindingParts, routingParts)
}

func matchTopicParts(bindingParts, routingParts []string) bool {
	if len(bindingParts) == 0 {
		return len(routingParts) == 0
	}
	if bindingParts[0] == "#" {
		if len(bindingParts) == 1 {
			return true
		}
		for i := range len(routingParts) + 1 {
			if matchTopicParts(bindingParts[1:], routingParts[i:]) {
				return true
			}
		}
		return false
	}
	if len(routingParts) == 0 {
		return false
	}
	if bindingParts[0] == "*" || bindingParts[0] == routingParts[0] {
		return matchTopicParts(bindingParts[1:], routingParts[1:])
	}
	return false
}

func parseSubscriptionRequest(payload []byte) (subscriptionRequest, error) {
	var req subscriptionRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return subscriptionRequest{}, fmt.Errorf("decode request: %w", err)
	}
	req.Market = strings.ToLower(strings.TrimSpace(req.Market))
	req.Topic = strings.ToLower(strings.TrimSpace(req.Topic))
	req.Symbol = strings.ToUpper(strings.TrimSpace(req.Symbol))
	req.Action = strings.ToLower(strings.TrimSpace(req.Action))
	if req.Action == "" {
		req.Action = "subscribe"
	}

	if req.Symbol == "" {
		return subscriptionRequest{}, errors.New("symbol is required")
	}
	if req.Market != "stocks" && req.Market != "options" {
		return subscriptionRequest{}, fmt.Errorf("unsupported market %q", req.Market)
	}
	if req.Topic == "" {
		return subscriptionRequest{}, errors.New("topic is required")
	}
	if req.Action != "subscribe" && req.Action != "sub" && req.Action != "unsubscribe" && req.Action != "unsub" {
		return subscriptionRequest{}, fmt.Errorf("unsupported action %q", req.Action)
	}
	return req, nil
}

func routeSubscription(req subscriptionRequest, stockShards, optionShards []*websocketShard) error {
	var shards []*websocketShard
	if req.Market == "stocks" {
		shards = stockShards
	} else {
		shards = optionShards
	}
	if len(shards) == 0 {
		return errors.New("no shards available")
	}
	key := req.Topic + "|" + req.Symbol
	start := hashToIndex(req.Symbol, len(shards))
	if req.Action == "unsubscribe" || req.Action == "unsub" {
		for offset := range len(shards) {
			idx := (start + offset) % len(shards)
			shard := shards[idx]
			shard.mu.Lock()
			_, exists := shard.subscriptions[key]
			if exists {
				delete(shard.subscriptions, key)
				shard.mu.Unlock()
				shard.input <- req
				return nil
			}
			shard.mu.Unlock()
		}

		return nil
	}

	for offset := range len(shards) {
		idx := (start + offset) % len(shards)
		shard := shards[idx]
		shard.mu.Lock()
		_, exists := shard.subscriptions[key]
		shard.mu.Unlock()
		if exists {
			return nil
		}
	}

	for offset := range len(shards) {
		idx := (start + offset) % len(shards)
		shard := shards[idx]
		shard.mu.Lock()
		if len(shard.subscriptions) < maxSubscriptionsPerSocket {
			shard.subscriptions[key] = req
			shard.mu.Unlock()
			shard.input <- req
			return nil
		}
		shard.mu.Unlock()
	}

	return fmt.Errorf("%w for %s %s", errNoWebsocketCapacity, req.Topic, req.Symbol)
}

func marketTopic(market massivews.Market, topic string) (massivews.Topic, error) {
	switch market {
	case massivews.Stocks:
		switch topic {
		case "trades":
			return massivews.StocksTrades, nil
		case "quotes":
			return massivews.StocksQuotes, nil
		case "min_aggs", "min-aggs", "minute_aggregates":
			return massivews.StocksMinAggs, nil
		case "sec_aggs", "sec-aggs", "second_aggregates":
			return massivews.StocksSecAggs, nil
		}
	case massivews.Options:
		switch topic {
		case "trades":
			return massivews.OptionsTrades, nil
		case "quotes":
			return massivews.OptionsQuotes, nil
		case "min_aggs", "min-aggs", "minute_aggregates":
			return massivews.OptionsMinAggs, nil
		case "sec_aggs", "sec-aggs", "second_aggregates":
			return massivews.OptionsSecAggs, nil
		}
	}
	return 0, fmt.Errorf("unsupported topic %q for market %q", topic, market)
}

func encodeMarketData(market massivews.Market, msg any) (string, string, []byte, error) {
	switch value := msg.(type) {
	case models.EquityTrade:
		payload, err := json.Marshal(value)
		marketName := string(market)
		if strings.HasPrefix(strings.ToUpper(value.Symbol), "O:") {
			marketName = string(massivews.Options)
		}
		return marketName + ".trades." + value.Symbol, value.Symbol, payload, err
	case models.EquityQuote:
		payload, err := json.Marshal(value)
		marketName := string(market)
		if strings.HasPrefix(strings.ToUpper(value.Symbol), "O:") {
			marketName = string(massivews.Options)
		}
		return marketName + ".quotes." + value.Symbol, value.Symbol, payload, err
	case models.EquityAgg:
		payload, err := json.Marshal(value)
		return string(market) + ".aggs." + value.Symbol, value.Symbol, payload, err
	case json.RawMessage:
		key, symbol, err := routingFromRaw(market, value)
		if err != nil {
			return "", "", nil, err
		}
		return key, symbol, value, nil
	case []byte:
		key, symbol, err := routingFromRaw(market, value)
		if err != nil {
			return "", "", nil, err
		}
		return key, symbol, value, nil
	default:
		return "", "", nil, fmt.Errorf("unsupported message type %T", msg)
	}
}

func routingFromRaw(market massivews.Market, payload []byte) (string, string, error) {
	var envelope struct {
		Event  string `json:"ev"`
		Symbol string `json:"sym"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return "", "", fmt.Errorf("decode raw event envelope: %w", err)
	}
	if envelope.Symbol == "" {
		return "", "", errors.New("missing symbol in event")
	}
	envelope.Symbol = strings.ToUpper(envelope.Symbol)

	marketName := string(market)
	if strings.HasPrefix(envelope.Symbol, "O:") {
		marketName = string(massivews.Options)
	}

	topic := topicFromMassiveEvent(envelope.Event)
	if topic == "" {
		topic = "event"
	}

	return marketName + "." + topic + "." + envelope.Symbol, envelope.Symbol, nil
}

func topicFromMassiveEvent(event string) string {
	switch strings.ToUpper(strings.TrimSpace(event)) {
	case "T":
		return "trades"
	case "Q":
		return "quotes"
	case "AM":
		return "min_aggs"
	case "A", "AS":
		return "sec_aggs"
	default:
		return strings.ToLower(strings.TrimSpace(event))
	}
}

func hashToIndex(key string, size int) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(key))
	return int(hasher.Sum32() % uint32(size))
}
