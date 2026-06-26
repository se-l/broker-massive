# broker-massive
Message Broker for Massive/Polygon connecting to RabbitMQ.

Use Massive.com go library https://github.com/massive-com/client-go. Implement a message broker focused on websockets only for now.
This service will be deployed as a docker container.
It needs to be able to spawn multiple websockets connection to subscribe to 10k+ symbols concurrently. We focus on option and stock symbols only.
Subscription requests are received via RabbitMQ and processed to establish websocket connections.
Each websocket connection will be managed by a separate goroutine to ensure efficient handling of multiple connections.
The clients are market data consumers, such as algo trading bots, risk engines, and market data writers.
For efficiency purposes, only parse a minimal amount of the incoming JSON message to determine the symbol and RabbitMQ routing key.
Ensure RabbitMQ channels are not written to concurrently to avoid race conditions. Rather, employ a worker pool where hash(ticker) maps to a specific worker goroutine.
This process and RabbitMQ will be on the same network, not necessrily on the same host.
Write simple test files that enable establishing a connection, subscribing to a stock symbol as well as option contracts and simply log the output as well as ingest
into a RabbitMQ queue.

## Docker

Build image:

```bash
docker build -t broker-massive:latest .
```

Run container:

```bash
docker run --rm \
  -e MASSIVE_API_KEY=your_api_key \
  -e MQHost=rabbitmq:5672 \
  -e MQVirtualHost=trading \
  -e MQUser=guest \
  -e MQPass=guest \
  -e MASSIVE_FEED=real_time \
  -e BROKER_SUBSCRIPTION_QUEUE=massive.subscriptions \
  -e BROKER_PUBLISH_EXCHANGE=massive.marketdata \
  -e BROKER_PUBLISH_WORKERS=32 \
  -e BROKER_STOCK_SHARDS=8 \
  -e BROKER_OPTION_SHARDS=8 \
  -e BROKER_MAX_SOCKETS=1 \
  broker-massive:latest
```

## Websocket behavior

- Automatic reconnect with backoff is enabled for every websocket shard.
- After reconnect, every shard resubscribes all previously assigned topic+symbol subscriptions.
- A hard cap of 1000 subscriptions is enforced per websocket connection.
- When a shard reaches 1000 subscriptions, new subscriptions are assigned to another shard with available capacity.
- Total active websocket shards are capped by `BROKER_MAX_SOCKETS` (default: `1`) to avoid exceeding account connection limits.

## Subscription request contract (RabbitMQ)

Messages consumed from `BROKER_SUBSCRIPTION_QUEUE` must be JSON:

```json
{
  "action": "subscribe",
  "market": "stocks",
  "topic": "trades",
  "symbol": "SPY"
}
```

Fields:

- `action` (optional): `subscribe`, `sub`, `unsubscribe`, or `unsub`.
  - If omitted, defaults to `subscribe` (backward compatible).
- `market` (required): `stocks` or `options`.
- `topic` (required): `trades`, `quotes`, `min_aggs`/`min-aggs`/`minute_aggregates`, `sec_aggs`/`sec-aggs`/`second_aggregates`.
- `symbol` (required): ticker/contract symbol. Normalized to uppercase.

Behavior:

- `subscribe`/`sub`: ensures the topic+symbol is assigned to one shard and subscribed upstream.
- `unsubscribe`/`unsub`: removes the existing topic+symbol assignment and sends an upstream unsubscribe for that shard.
- `unsubscribe` for a non-existing assignment is treated as a no-op.

## Run locally (without Docker)

The broker can read runtime config from YAML files in the project root:

- `config.yaml` (committed baseline/defaults)
- `config.local.yaml` (optional local overrides, ignored by git)

Load order is:

1. `config.yaml`
2. `config.local.yaml`
3. Environment variables (highest precedence)

### Local setup

1. Keep `config.yaml` as the vanilla baseline.
2. Create your local override file:

```bash
cp config.yaml config.local.yaml
```

3. Edit `config.local.yaml` with your local values (especially `massive_api_key`).
4. Run locally:

```bash
go run ./websocket
```

You can still override any value ad hoc with env vars, for example:

```bash
MASSIVE_API_KEY=your_api_key go run ./websocket
```

## Live connection test (stocks + options)

The websocket package includes an opt-in integration test that uses your API key, opens real stock and options websocket clients, subscribes to both symbols, and waits for live events.

Required environment variables:

- `MASSIVE_API_KEY`
- `MASSIVE_TEST_OPTION_SYMBOL` (example: `O:SPY250117C00500000`)

Optional:

- `MASSIVE_TEST_STOCK_SYMBOL` (defaults to `SPY`)
- `MASSIVE_FEED` (defaults to `real_time`)

Run:

```bash
MASSIVE_API_KEY=your_api_key \
MASSIVE_TEST_OPTION_SYMBOL=O:SPY250117C00500000 \
go test ./websocket -run TestLiveMassiveConnectionStocksAndOptions -count=1 -v
```