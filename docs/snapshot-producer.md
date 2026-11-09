# Snapshot producer → injector pipeline

Two different paths exist. Do not confuse them:

```text
vendor snapshot path
  massive-rpc (Recorder) --AMQP--> trino-injector --> r2.market.option_quote_snapshot
                                      |
                                      +--> surface-calibration --> massive.surfaces

Mind backtest snapper
  Fino.ChainSnap --> option_quote_bar_second + equity_quote_bar_second (Trino)
```

`Fino.ChainSnap` reads the **bar** tables. It does not read
`option_quote_snapshot`; that table is the vendor snapshot product with greeks/IV/OI.

## Containers

| compose service | container (ENV=dev) | role |
|---|---|---|
| `massive-rpc` | `dev-massive-rpc-1` | gRPC data plane **and the recorder/producer**; `Recorder/Start`, `Stop`, `Status`, `Once` |
| `trino-injector` | `dev-trino-injector-1` | `RPC_MODE=injector`; consumes `trino.injector.snapshots`, decodes Arrow, inserts into Trino |
| `surface-calibration` | `dev-surface-calibration-1` | consumes the same snapshots exchange and publishes surfaces |

All three use `sebastianluen/massive-rpc:${ENV}`; `RPC_MODE=server|injector|calibration`
selects the entry point. There is no separate "producer" container today.

## Read path

- **Current ET session:** `QCPrices.option_quote_snapshot_asof` (and `ChainSnap.snap`)
  read the latest `option_quote_snapshot` capture at or before the requested timestamp.
  Snapshots only cover the ongoing session, so this is the only fresh source until the
  session's second bars are built.
- **Past sessions:** `option_quote_bar_second` / `equity_quote_bar_second` are assumed
  loaded; the snapshot table is not queried.

`ChainSnap.snap` falls back to the bar tape when the current session has no usable snapshot
yet. `max_age_s` is measured against the snapshot's `quote_ts`, not its `snapshot_ts`.

The recorder is a goroutine inside `massive-rpc`, started by RPC or by
`RECORDER_UNDERLYING` on boot (compose auto-start).

## Flow

1. `Recorder/Start` (or `RECORDER_UNDERLYING`) creates one goroutine per underlying.
2. `GET /v3/snapshot/options/{underlying}` at 250 contracts/page; one live cross-section.
   The vendor row carries `underlying_asset.price`, so `underlying_price` is populated from
   the chain itself; no separate `FetchRequest` for `equity_quote` is needed.
3. One capture → one Arrow IPC message to `massive.snapshots`, routing key
   `options.chain.<UNDERLYING>` (headers: `underlying`, `snapshot_ts_ns`, `rows`,
   `dataset`, `schema_version`). `snapshot_ts` is identical for every row of that capture.
4. `trino-injector` consumes `trino.injector.snapshots` (binding `options.chain.*`), inserts
   one `snapshot_ts` group, acks after the Iceberg commit; failures go to
   `massive.snapshots.dlq` through `massive.snapshots.dlx`.
5. `surface-calibration` consumes the same exchange and publishes `surfaces.<id>.<U>`.

## Live sampling only

The recorder is a live sampler: every `interval_seconds` it captures the current chain and
writes one snapshot. There is no replay window and no `REPLAY`/`REPLAY_VENDOR` source in the
service path.

`Once` is one ad hoc live snapshot. `RECORDER_INTERVAL_SECONDS` minimum is 30.

The snapshot table is append-only: every capture gets a new `snapshot_ts`. "Latest snap" is a
query pattern, not a storage behaviour:

```sql
SELECT *
FROM r2.market.option_quote_snapshot
WHERE underlying = 'PLTR'
  AND snapshot_ts = (
    SELECT max(snapshot_ts)
    FROM r2.market.option_quote_snapshot
    WHERE underlying = 'PLTR'
  );
```

## Drive it with docker compose

The stack is `deploy/stacks/massive.yml`:

```bash
cd ~/repos/deploy

# build once
just build massive-rpc dev

# continuous live recorder, 10-minute cadence
RECORDER_UNDERLYING=PLTR RECORDER_INTERVAL_SECONDS=600 \
  just up dev massive massive-rpc

docker logs -f dev-massive-rpc-1
curl -s localhost:9090  # gRPC, use grpcurl for Status
```

`massive-rpc` now reads `RECORDER_UNDERLYING` on boot and starts the recording
automatically. Leave it empty to keep the service as a pure gRPC data plane.

Equivalent RPC call without auto-start:

```bash
grpcurl -plaintext -d '{"underlying":"PLTR","interval_seconds":600}' \
  localhost:9090 massive.v1.Recorder/Start

grpcurl -plaintext -d '{"underlying":"PLTR"}' \
  localhost:9090 massive.v1.Recorder/Stop
```

One-shot (ad hoc) capture through compose:

```bash
docker compose -p dev --env-file ~/repos/deploy/stacks/dev/.env \
  -f ~/repos/deploy/stacks/massive.yml run --rm \
  -e ONESHOT_CAPTURE=1 \
  -e ONESHOT_UNDERLYING=PLTR \
  -e ONESHOT_SOURCE=live \
  massive-rpc
```

## Environment variables

### Producer — `massive-rpc`

| variable | default | meaning |
|---|---|---|
| `MASSIVE_API_KEY` | required | vendor REST key |
| `MASSIVE_BASE_URL` | `https://api.massive.com` | vendor base URL |
| `MASSIVE_FEED` | `RealTime` | websocket feed for `EquityWatch` |
| `RPC_ADDR` | `:9090` | gRPC listen address |
| `RECORDER_UNDERLYING` | empty | auto-start this underlying; empty = no auto-start |
| `RECORDER_INTERVAL_SECONDS` | `600` | live cadence; min 30 |
| `RECORDER_DEFAULT_INTERVAL` | `600` | used when `Start.interval_seconds=0` |
| `RECORDER_TABLE` | empty | qualified table override |
| `RECORDER_SINK` | `amqp` | `amqp`, `trino`, or `both` |
| `SNAPSHOT_EXCHANGE` | `massive.snapshots` | fan-out exchange |
| `SNAPSHOT_TABLE` | `r2.market.option_quote_snapshot` | default table |
| `CHAIN_CACHE_TTL` | `30` | gRPC ChainSnapshot cache seconds |
| `MQHOST` / `MQVHOST` / `MQUSER` / `MQPASS` | — | RabbitMQ |
| `TRINO_URL` | `http://host.docker.internal:18080` | Trino |

### Injector — `trino-injector`

| variable | default |
|---|---|
| `RPC_MODE` | `injector` |
| `SNAPSHOT_EXCHANGE` | `massive.snapshots` |
| `INJECTOR_QUEUE` | `trino.injector.snapshots` |
| `INJECTOR_BINDING` | `options.chain.*` |
| `INJECTOR_DLX` | `massive.snapshots.dlx` |
| `INJECTOR_DLQ` | `massive.snapshots.dlq` |
| `SNAPSHOT_TABLE` | `r2.market.option_quote_snapshot` |
| `INJECTOR_PREFETCH` | `1` |
| `INJECTOR_HEALTH_ADDR` | `:8081` |
| `TRINO_URL` | `http://127.0.0.1:18080` |

### One-shot — `ONESHOT_CAPTURE=1`

`ONESHOT_UNDERLYING`, `ONESHOT_SOURCE` (`live`/`replay`/`replay-vendor`),
`ONESHOT_START`, `ONESHOT_END`, `ONESHOT_TABLE`.

## Equity data caveat

The snapshot message carries **one** `underlying_price` per capture (the vendor's
`underlying_asset.price`). It does **not** carry a
separate equity quote/bar series. If you need equity bars alongside the chain, that is a
new producer/table, not something `option_quote_snapshot` stores today.
