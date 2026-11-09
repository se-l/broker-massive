# The integration test: one replayed session, every hop asserted

Status: implemented 2026-11-01. Code: `internal/integration/` (runner),
`cmd/integration-test` (CLI), `cmd/calibration` (the surface service),
`rpc/replay.go` (historical chain source).

## What it proves

For PLTR on Friday 2026-10-30, two ten-minute windows (10:00-10:10, 10:10-10:20
America/New_York):

```
warehouse ticks (r2.market.option_quote_tick / option_trade_tick / equity_trade_tick)
  -> replay chain, one Arrow payload per window      [capture container]
  -> RabbitMQ  massive.snapshots  options.chain.PLTR
       -> trino.injector.snapshots     -> Trino -> Iceberg   [trino-injector]
       -> surface.calibration.snapshots -> IV surface         [calibration]
            -> RabbitMQ massive.surfaces  surfaces.<calibration_id>.PLTR
                 -> asserted here with the EXACT binding the Lean instance will use
```

Everything after the capture runs from Docker containers. `docker ps` (or
Portainer) shows the services, `docker logs -f` shows each hop in order.

## Why the capture is a replay

The vendor REST API serves the **current** chain only. A historical 10:00 window
cannot be fetched from it, so the chain is rebuilt from the warehouse:

- a contract is in the window when it has a usable quote in `[start, end)`
  (bid and ask present, positive, ask >= bid, both below \$1,000);
- the row carries that window's **last** quote per contract and the window's last
  trade;
- `underlying_price` is the last equity print at or before the window end;
- greeks, implied volatility, open interest and break-even are NULL: the vendor
  computes them, and recomputing them here would make the test assert its own maths.

`REPLAY_VENDOR` also exists (today's chain stamped with the window's timestamp).
It exercises the transport but its parameters are not calibratable; it is a
plumbing check only.

The publish path is identical in all modes: `buildChain` -> Arrow IPC -> one AMQP
message per capture -> consumers.

## The services

| container | role | health |
|---|---|---|
| `massive-rpc` | gRPC data plane + recorder (`ONESHOT_CAPTURE=1` for a containerised single step) | gRPC health, reflection |
| `trino-injector` | `RPC_MODE=injector`: snapshot queue -> Iceberg | `:8081/readyz` |
| `surface-calibration` | snapshot queue -> surface -> `massive.surfaces` | `:8082/healthz` |

```bash
docker network create fino_net    # once per host (see fino-docker-stack)
docker compose -f deploy/stacks/massive.yml up -d
```

Each capture is `docker run --rm --env-file <Fino docker/.env> --network host
-e ONESHOT_CAPTURE=1 -e ONESHOT_UNDERLYING=PLTR -e ONESHOT_SOURCE=replay
-e ONESHOT_START=... -e ONESHOT_END=... massive-rpc:test`.

## Surface identity, and the Lean filter

`calibration_id = "ivs_" + sha256(canonical config)[:12]`, Fino's identity rule
(`IVSurfaceStore.surface_id`). It rides in three places and all three must agree:

1. the AMQP **routing key**: `surfaces.<calibration_id>.<UNDERLYING>`;
2. the AMQP **header** `calibration_id`;
3. the JSON **body** field `calibration_id`.

Lean filters the surface it wants with an exact binding:

```ruby
surfaces.<calibration_id>.*      # or surfaces.<calibration_id>.PLTR
```

The runner declares exactly that binding, so a message reaching it is proof the
filter works. Config `raw_svi_provisional` (`go-svi-0.1`, 10-minute windows,
|k| <= 0.5, >= 3 quotes per tenor) hashes to `ivs_de856cc51874`.

`calibration_id` is the id the R2 row is written under (`r2.market.iv_surface_event`,
column `surface_id`). The injector's raw table and the surface table therefore share
one key: given a published surface, both rows are reachable by it.

## Provisional calibration core — read this before trusting a surface

`calibration/` fits **SVI per tenor on forward moneyness with the forward taken as
spot** (r = q = 0), inverting mid prices with a Black model. It is a transport
fixture, not Fino's product:

- Fino fits **SSVI** with `RoseFit` (B-spline IV curves, Rose maturity
  strike-to-ATM normalization, Levendorskii theta/rho/psi with butterfly and
  calendar no-arbitrage constraints, plus per-tenor Kalman smoothing);
- the forward here ignores carry, so short-dated tenors are visibly biased;
- no "common/smooth" variant is published yet — that is the Kalman stage in
  `IVSurfaceStore.kalman_rows`, and it needs the vendor's own IVs to be meaningful.

Sampling per contract per window is also missing: the fixture takes every contract
in the replay chain, not a stratified sample. All of that is the Julia core's job
when it is wired to this service.

## What is still to be built

1. **Surface rows into R2** — publish-and-persist: `iv_surface_event` rows keyed by
   `(underlying, surface_id, ts_end)` with `surface` = the published JSON. It belongs
   beside the raw insert so the CALIBRATION_ID printed on a message always resolves
   to a row.
2. **Julia core behind the same contract** — `RoseFit` + Kalman, emitting this JSON
   shape and this `calibration_id`, so swapping the fixture changes no consumer.
3. **Common (smoothed) surface publication** — a second routing key
   `surfaces.<kalman_id>.<UNDERLYING>` and the `common = true` flag Lean filters on.
4. **Continuous session mode** — `Recorder/Start` with
   `source=REPLAY, start_ns=..., window_seconds=600, end_ns=...` walks a whole session
   window by window at wall-clock pace; the same assertions run per window.

## Running it

```bash
# 1. stack up (builds rpc image, restarts the three services)
docker compose -f deploy/stacks/massive.yml up -d

# 2. the replay
UNDERLYING=PLTR SESSION=2026-10-30 WINDOWS=10:00-10:10,10:10-10:20 \
  go run ./cmd/integration-test -capture-image massive-rpc:test -out /tmp/integration-report.json
```

The report is JSON (`/tmp/integration-report.json`) plus a per-window table: capture
exit code and rows, Iceberg row count for the window, service counters, and the
surface message with its id, tenors, status, byte size and content hash.
