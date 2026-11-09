# The snapshot recorder — control plane and Trino sink

Status: implemented 2026-11-01 in `rpc/` (`massive.v1.Recorder`, `rpc/recorder.go`,
`rpc/trino.go`). Companion to `rest-service.md`, which covers the data plane.

## What it does

A long-lived goroutine per underlying:

1. `GET /v3/snapshot/options/{underlying}` in 250-row pages until the chain is drained.
2. Flatten the nested vendor object into one row per contract.
3. Publish one Arrow IPC message per capture to `massive.snapshots` (default), and/or insert
   the rows into Iceberg through Trino (`RECORDER_SINK=trino|both`).

`Start` takes the first snapshot immediately and then ticks on a fixed wall-clock
interval. The ticker is armed before the first capture, so a 10-minute cadence stays
10 minutes instead of drifting by one snapshot duration per cycle.

## Sinks

`RECORDER_SINK` selects where a capture goes:

| value | behaviour |
|---|---|
| `amqp` (default) | publish one message to `massive.snapshots`, routing key `options.chain.<UNDERLYING>` |
| `trino` | direct `INSERT` through Trino (the pre-fan-out behaviour) |
| `both` | publish and insert; the transition mode |

The AMQP message body is one Arrow IPC stream with every row of the capture; headers carry
`underlying`, `snapshot_ts_ns`, `rows`, `dataset` and `schema_version`. A consumer never sees a
partial cross-section. The publisher is persistent, but an exchange with no bound queue drops
messages: start the injector before the recorder.

The table defaults to `r2.market.option_quote_snapshot` and is created by the injector (or by the
recorder in `trino`/`both` mode) on first use:

```
underlying, symbol, snapshot_ts, quote_ts, trade_ts,
bid_price, bid_size, bid_exchange_id,
ask_price, ask_size, ask_exchange_id,
mid_price, last_trade_price, last_trade_size,
implied_volatility, delta, gamma, theta, vega, rho,
open_interest, break_even_price, underlying_price,
expiration_date, strike_price, contract_type, multiplier
```

Prices are integer basis points (`$0.0001`), matching the tick tables. `snapshot_ts` is
the capture time and is identical for every row of one capture; `quote_ts` is the
vendor's `last_quote.last_updated`, which can be hours old after the close and must
not be read as "this printed now".

## RPC or RabbitMQ for the control plane?

The question is what the recorder listens to: an RPC call or a queue.

| | RPC (`Recorder.Start/Stop/Status/Once`) | RabbitMQ command topic |
|---|---|---|
| call semantics | synchronous; ack means "recording is running" | fire-and-forget; ack means "queued" |
| failure | the caller gets a status code and a message | publisher succeeds even if no recorder consumes it |
| discovery | one address (`massive:9090`), reflection lists the API | exchange + queue + binding conventions |
| fan-out | one caller per call; the service owns state | many consumers can react to one command |
| durability | none: if the service is down, the call fails | messages survive a service restart |
| ops surface | one process, no broker | broker, vhosts, queues, dead letters |
| Dagu | `grpcurl -d '{...}' massive:9090 massive.v1.Recorder/Start` | publish a JSON message, then reconcile |
| state | recorder state lives in the service; `Status` is the truth | state must be reconstructed from messages or a store |

**Recommendation: RPC for recorder control.** Start/Stop are commands with an immediate,
observable result. There is no fan-out (one recorder owns one underlying) and no benefit
to a durable command queue: if the service is down, nothing is recording anyway, and a
queued "start" that fires hours later is worse than a failed call that Dagu retries.

RabbitMQ remains the right transport for the **live tick fan-out** (`massive.marketdata`),
where one producer feeds many consumers and losing a consumer must not lose the stream.
The two planes are complementary:

- request/response and commands → RPC;
- one-to-many events → RabbitMQ.

The one place durability would help is recorder state across a restart. Today a restart
ends recordings (the map is in memory). Dagu's schedule is the recovery path: it calls
`Start` again on the next run. If that becomes insufficient, persist the active
recordings to a small table and re-arm them on boot; do not move the control plane to a
queue for this.

## A short RPC primer, in this codebase's terms

- **Protobuf** is the schema language. `proto/massive/v1/massive.proto` defines messages
  and services; `protoc` generates Go, `protojl` generates Julia.
- **Unary** = one request, one response (`Recorder.Start`). **Server streaming** = one
  request, many responses (`MassiveData.Fetch`, `EquityWatch.Watch`). There is no
  client-streaming or bidirectional use here.
- **Deadline** = an absolute time budget the client attaches; the server should stop
  when it expires. A deadline is not a retry policy — this service retries the vendor,
  not the client.
- **Status codes** are part of the API: `INVALID_ARGUMENT` (bad request),
  `UNAVAILABLE` (vendor or Trino down), `FAILED_PRECONDITION` (schema version mismatch),
  `NOT_FOUND` (unknown cursor), `DEADLINE_EXCEEDED`.
- **Reflection** is enabled, so `grpcurl` can list and call the service without the
  `.proto` file.

## The Trino injector

The writer is the same image with `RPC_MODE=injector`:

- consumes queue `trino.injector.snapshots`, bound to `massive.snapshots` with `options.chain.*`;
- decodes the Arrow body, `INSERT`s the capture, acks only after the Iceberg commit;
- on error, `Nack(requeue=false)` routes the message to `massive.snapshots.dlq` through
  `massive.snapshots.dlx` instead of silently losing it;
- exposes `GET /readyz` and `/healthz` on `:8081` (the binary also has a `healthcheck`
  subcommand because the distroless image has no curl).

It is a long-lived consumer, not a per-message job: a container per snapshot would pay process
startup, RabbitMQ reconnect and topology declaration every tick. Docker owns the process
(`restart: unless-stopped`); Dagu only ensures it is up and ready before the recorder publishes.

## Dagu

```yaml
steps:
  - name: injector-up
    command: docker compose -f /home/ubuntu/deploy/stacks/massive.yml up -d trino-injector
  - name: injector-ready
    depends: injector-up
    command: curl -fsS http://127.0.0.1:8081/readyz
  - name: start-abt-recording
    depends: injector-ready
    command: >
      grpcurl -plaintext -d '{"underlying":"ABT","interval_seconds":600}'
      massive:9090 massive.v1.Recorder/Start
  - name: stop-abt-recording
    command: >
      grpcurl -plaintext -d '{"underlying":"ABT"}'
      massive:9090 massive.v1.Recorder/Stop
```

A ready-made DAG is in `docs/dagu/massive-injector-up.yaml`.

`Once` is the ad-hoc variant: it takes one snapshot synchronously and returns the row
count, which makes it usable as a Dagu step whose success is the row count being
non-zero.

## Sizing and failure modes

- ABT: 1 100 contracts, 5 vendor pages, ~2 s of vendor time, ~8-10 s of Trino time.
- One INSERT statement is atomic in Iceberg. The sink keeps a capture in one statement
  up to 2 000 rows (~400 KB of SQL, under Trino's 1 MB query-length default); larger
  chains are split, and a failed split leaves a partial `snapshot_ts` that consumers
  should detect with `count(*) GROUP BY snapshot_ts`.
- A 5-minute cadence is 288 Iceberg commits/day per underlying, each a small Parquet
  file. Partition by `day(snapshot_ts)` and schedule `ALTER TABLE ... EXECUTE optimize`
  (or a rewrite job) rather than letting file count grow for a year.
- `Stop` cancels the in-flight capture. Trino may still finish a statement whose client
  hung up; the next capture can queue behind it for a few seconds.
- The recorder does not write `LoadLedger` and never touches the tick tables. Snapshot
  rows are not tape rows: `sequence_number` is absent and `quote_ts` is the quote's own
  time.
