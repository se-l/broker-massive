# REST fetching as a service — transport and payload contract

Status: implemented 2026-11-01 in `rpc/` (`massive.v1.MassiveData`, `massive.v1.EquityWatch`).
This document records the options, the measurements and the recommendation; the recorder's
control plane and Trino sink are in `recorder.md`.

## TL;DR

- **Yes, the official client covers the REST endpoints.** `client-go/v3/rest` is generated from
  the vendor's OpenAPI spec and has all five calls Fino uses, plus pagination helpers.
- **Do not put rows in protobuf or FlatBuffers.** Put a *protobuf envelope* around **Apache
  Arrow IPC bytes**. Arrow's metadata is itself FlatBuffers, its body is columnar, and both Julia
  (`Arrow.jl`) and .NET (`Apache.Arrow`) read it without per-row decoding.
- **gRPC is the right RPC**, because it is the only typed RPC stack already in the Fino tree
  (`gRPCClient.jl`, `ProtoBuf.jl`) and it gives deadlines and server streaming for free. One
  unary/server-streaming method returning `bytes` chunks is enough; no Arrow Flight.
- **A c-shared Go library is fast enough but still the wrong call**: measured 33.7 ns per ccall
  and 8 GiB/s for a 16 MiB buffer, but the Go runtime would own threads, signals and a GC inside
  the Julia process, and a panic aborts the host. If you want no daemon, use a **CLI subprocess
  writing Arrow to stdout**, not a `.so`.

Measured on one 50 000-row option-quote page (synthetic but vendor-shaped): vendor JSON
14.3 MB → Arrow IPC 2.29 MB; Julia decoding 175 ms + 94 ms and ~90 MB of allocations → 0.2 ms
to open the Arrow table.

---

## 1. What exists today

**`broker-massive`** — Go 1.27, `github.com/massive-com/client-go/v3 v3.3.0`. It currently imports
only `client-go/v3/websocket`; the REST package is already in the module but unused. It fans
websocket subscriptions into RabbitMQ (`massive.marketdata`), one JSON message per event.

**`Fino.jl/src/market_data/Massive.jl`** — 870 lines: an owned `HTTP.Client` per worker, retry
and deadline handling, client-pool swapping on a wedged HTTP/2 connection, cursor paging, and
per-endpoint limit ceilings. It is the piece that hurts: a 50 000-row raw page is 25–50 MB of
JSON, held in channels two pages deep, and parsed into `Dict`s before becoming typed structs.

The transport question only matters if the service removes that work. It does — but only if the
boundary is columnar.

---

## 2. The vendor client covers the REST surface

Verified against `~/go/pkg/mod/github.com/massive-com/client-go/v3@v3.3.0/rest/gen` (145 generated
operations):

| Fino call | Generated method | Path |
|---|---|---|
| equity trades | `GetStocksTradesWithResponse` | `/v3/trades/{stockTicker}` |
| equity quotes | `GetStocksQuotesWithResponse` | `/v3/quotes/{stockTicker}` |
| option trades | `GetOptionsTradesWithResponse` | `/v3/trades/{optionsTicker}` |
| option quotes | `GetOptionsQuotesWithResponse` | `/v3/quotes/{optionsTicker}` |
| option contracts | `ListOptionsContractsWithResponse` | `/v3/reference/options/contracts` |
| chain snapshot | `GetOptionsChainWithResponse` | `/v3/snapshot/options/{underlying}` |
| aggregates, last trade/quote | `GetOptionsAggregatesWithResponse`, `GetLastOptionsTradeWithResponse`, … | |

### Caveats in v3.3.0 that the service must own

1. **Hard 60 s timeout.** `rest/client.go:63` builds `http.Client{Timeout: 60 * time.Second}` and
   there is no `WithHTTPClient` option. A healthy 50k-row page lands in ~40 s (Fino's measurement),
   so this is a *per-attempt* cap, not a service timeout. Wrap each attempt in a retry loop with a
   fresh context; expect occasional 60 s failures on the big pages.
2. **No retries and no rate limiting** anywhere in `rest/` (grep: no `Retry`). Both belong in the
   service.
3. **The pagination iterator is the slowest possible path.** `rest/iterator.go:126` walks the
   typed result and, *per row*, does `json.Marshal(item)` then `json.Unmarshal` into
   `map[string]any`. For 50 000 rows that is 50 000 marshal/unmarshal round trips and two full
   object graphs. Do not use `NewIteratorFromResponse` on the bulk path.
4. **Generated models are pointer-per-field.** `ParseGetOptionsQuotesResponse` eagerly unmarshals
   into `*[]struct{ ... *float64 ... }` and also keeps `Body []byte`. That is two copies of the
   page and one allocation per field per row.
5. `rest.NewWithOptions` **panics** on a missing key or client construction error — fine for a CLI,
   wrong for a daemon.

**Recommended use of the library:** take the generated *request builders*
(`gen.NewGetOptionsQuotesRequest`, `gen.NewGetOptionsChainRequest`, …), attach the API key with the
same editor function, and execute against your own `http.Client` (per-worker pool, 10-minute
timeout, `MaxConnsPerHost`). Then read `resp.Body` and decode **once** with a lean struct or,
better, a `json.Decoder` token walk straight into Arrow builders. You keep the generated URL,
parameter and auth surface without paying for the typed model or the iterator.

This is still "using the official client" for everything that changes when the vendor changes
(paths, parameter names, enums); it just does not use the parts that were written for
convenience rather than throughput.

---

## 3. What the boundary actually costs

Synthetic vendor-shaped option-quote page, 50 000 rows, 14 fields (8 that Fino stores, plus
`participant_timestamp`, `trf_timestamp`, `tape`, `conditions`, `id`, `correction`). Julia 1.13.1,
Arrow.jl 2.8.1, JSON.jl, no compression, single host.

| stage | payload | CPU | allocation |
|---|---:|---:|---:|
| vendor JSON | 14.3 MB | — | — |
| `JSON.parse` → `Dict` | | 175 ms | 86.3 MB |
| `Dict` → typed structs (Massive.jl's `_bp`/`_ns` pass) | | 94 ms | 3.4 MB |
| **current Julia path, per page** | **14.3 MB** | **~270 ms** | **~90 MB** |
| Arrow IPC | 2.29 MB | — | — |
| `Arrow.Table(bytes)` (lazy) | | 0.2 ms | ~0 |
| scan 2 numeric columns (100k values) | | 0.1 ms | ~0 |
| copy one 50k `Float64` column | | 30 µs | 0.4 MB |

Caveats: this is a reconstruction, not a captured page. Fino's own notes put real raw pages at
25–50 MB, so the JSON column is 1.7–3.5× worse than measured here. Arrow IPC numbers are
representative of the shape, not a promise.

Two conclusions:

- **The wire is not the problem.** 2.29 MB is ~18 ms on 1 GbE and ~2 ms on 10 GbE; the vendor
  page takes 1.24–1.40 s. Optimising the RPC transport further is pointless. What matters is
  **request count** (cache, single-flight, batching) and **not regressing** the 270 ms/90 MB
  client-side bill.
- **Arrow is the only format here that removes work rather than moving it.** Protobuf rows would
  shift the 50k-row decode into generated Julia/C# code and keep the per-row cost. FlatBuffers
  would remove the decode, but you would hand-write accessors in two languages — the thing you
  want to avoid.

---

## 4. Options considered

| option | schema | Julia client | .NET client | verdict |
|---|---|---|---|---|
| **gRPC + protobuf envelope + Arrow IPC `bytes`** | proto for the request, Arrow for rows | `gRPCClient.jl` + `ProtoBuf.jl` + `Arrow.jl` (all already deps) | `Grpc.Net.Client` + `Apache.Arrow` | **recommended** |
| HTTP POST/GET + Arrow IPC body | Arrow only, request in query/JSON | `HTTP.jl` + `Arrow.jl` | `HttpClient` + `Apache.Arrow` | simplest spike; loses typed contract, deadlines, multiplexing |
| gRPC + protobuf rows | `.proto` per dataset | `ProtoBuf.jl` | generated C# | rejected: per-row decode, schema duplicated per dataset |
| FlatBuffers direct | `.fbs` + hand-written accessors | `FlatBuffers.jl` exists but is low-level | FlatBuffers C# | rejected: two hand-written schema layers; Arrow already uses FlatBuffers for metadata |
| Arrow Flight | Flight protocol | **no maintained Julia package** (not in the General registry) | `Apache.Arrow.Flight` | rejected for now; would be the standard answer with a Julia client |
| c-shared Go `.so` + `ccall` | C ABI | `Libdl`/`ccall` | P/Invoke | fast, but wrong ownership model — see below |
| Go CLI subprocess, Arrow on stdout | Arrow IPC | `open(cmd)` + `Arrow.Stream` | `Process` + `Apache.Arrow` | good no-daemon fallback for batch |
| RabbitMQ request/reply | existing `MessagePb` | existing AMQP client | existing | fine for small control messages, poor for 50 MB pages |

### The c-shared option, measured

A two-function Go library built with `-buildmode=c-shared` produced a 2.0 MB `.so`. From Julia:

| call | result |
|---|---|
| `ccall` → Go `int64 add` | **33.7 ns/call** over 5 000 000 calls |
| one 16 MiB buffer fill in Go | **1.95 ms** (8.0 GiB/s) |
| process RSS after the calls (Julia baseline included) | 227 MiB |

So the speed objection is false: crossing the boundary is cheap, and the transfer is memory
bandwidth. The real objections are ownership:

1. **A panic in an exported Go function is not recoverable across the cgo boundary** — there is no
   Go frame above it to `recover`, so the whole Julia process dies. In a trading process that is
   the worst possible failure mode.
2. **Two GCs, one address space.** Go returns freed heap to the OS lazily; RSS stays pinned in the
   Julia process. `GOMAXPROCS` background threads compete with Julia's scheduler.
3. **Two runtimes owning signals.** Go installs handlers (SIGSEGV/SIGBUS/SIGURG, …) at init; Julia
   also owns signals for its own runtime. Conflicts are rare, platform-specific and miserable to
   debug.
4. **A c-shared library cannot be unloaded.** Upgrading the client means restarting Julia.
5. **cgo pointer rules forbid the zero-copy dream.** A Go-allocated buffer may not be retained by
   C/Julia after the call returns, so every page is copied into caller-owned memory or behind an
   opaque handle. You pay the copy anyway.
6. Build/ABI surface: a platform-specific `.so`/`.dylib`/`.dll` per OS and architecture, glibc
   coupling on Linux, and a Go toolchain in the build path of every consumer.

**Verdict: don't.** Not because it is slow — because it puts a foreign runtime's failure modes
inside the process that must not die.

If the goal is "no daemon", the honest version is a **subprocess**: `massive-fetch --dataset
option_quote --symbol O:... --from ... --format arrow` writing IPC to stdout. Julia does
`open(cmd)` and `Arrow.Stream(io)`. Go stays in its own process, startup is single-digit
milliseconds, and there is no `.so`, no ABI, no signal sharing. It gives up connection reuse,
the shared cache and single-flight — which is exactly what a backfill of 1 162 contracts needs,
so it is a batch tool, not the architecture.

---

## 5. Recommended design

One binary, two planes. Keep it in `broker-massive`: the websocket fan-in and the REST service
share config, metrics, credentials and lifecycle. Two listeners in one process is less ops than
two containers.

```
                 ┌──────────────────────────── broker-massive ───────────────────────────┐
Fino / Lean ───► │ gRPC :9090  Fetch/Chain → Arrow IPC chunks                             │
                 │   ├─ request cache + single-flight                                     │
                 │   └─ vendor REST (client-go gen request builders, own http.Client)     │
Massive WS ────► │ websocket shards → RabbitMQ massive.marketdata (live JSON tape)        │
                 │ Recorder → RabbitMQ massive.snapshots (Arrow, one msg per capture)     │
                 └────────────────────────────────────────────────────────────────────────┘
                                             │
                    ┌────────────────────────┴─────────────────────────┐
                    ▼                                                  ▼
          surface calibration (queue)                     trino-injector (queue)
                                                          → Trino → Iceberg on R2
```

### 5.1 Proto

```proto
syntax = "proto3";
package massive.v1;

service MassiveData {
  rpc Fetch (FetchRequest) returns (stream Batch);
  rpc Chain (ChainRequest) returns (stream Batch);
  rpc Contracts (ContractsRequest) returns (stream Batch);
}

message FetchRequest {
  string dataset = 1;       // option_quote | option_trade | equity_quote | equity_trade
  repeated string symbols = 2;
  int64 start_ns = 3;       // epoch ns, inclusive
  int64 end_ns = 4;
  int32 limit = 5;          // 0 = endpoint ceiling; values < 1000 are raised
  bool descending = 6;
  string schema_version = 7;
  string cursor = 8;        // resume from Batch.cursor
}

message ChainRequest {
  string underlying = 1;
  string as_of = 2;         // accepted for future use; the snapshot is always current
  int32 limit = 3;          // ignored: always 250 (the vendor ceiling)
  string schema_version = 4;
}

message Batch {
  bytes arrow_ipc = 1;      // complete IPC stream: schema + one record batch
  int64 rows = 2;
  int64 page = 3;
  string cursor = 4;        // opaque; never the vendor next_url
  string schema_version = 5;
  int64 captured_at_ns = 6; // one value for every batch of a chain capture
}
```

Why `bytes` and not `repeated Row`: protobuf `bytes` is length-delimited and passed through
without re-encoding. The row schema lives in the Arrow stream, so adding a column does not change
the `.proto` and does not break old clients.

**Never return the vendor's `next_url`.** It can carry `apiKey` in the query string. Mint an
opaque cursor (server-side map, 10-minute TTL) or re-issue the request from stored parameters.

### 5.2 Arrow schemas — warehouse-ready, one per dataset

The service should emit exactly the columns Fino's warehouse tables hold, including unit
conversion (`price * 10_000` into `Int32` basis points, epoch ns timestamps) and nullability.
That is the point of moving the client: the vendor's quirks and units get normalised once, in one
language, instead of in `Massive.jl` structs and again in any .NET consumer.

`option_quote` (matches `OptionQuoteTick`):

| column | Arrow type | nullable |
|---|---|---|
| `sip_timestamp_ns` | int64 | no |
| `sequence_number` | int64 | yes |
| `bid_price_bp` | int32 | yes |
| `bid_size` | int32 | yes |
| `bid_exchange_id` | int32 | yes |
| `ask_price_bp` | int32 | yes |
| `ask_size` | int32 | yes |
| `ask_exchange_id` | int32 | yes |

`option_trade` adds `price_bp` (int32), `size` (int32), `exchange_id` (int32), `correction`
(int32), `conditions` (`list<int32>`); `equity_*` add `participant_timestamp_ns`, `trade_id`,
`tape`. `option_contract` is `ticker` (string), `underlying` (string), `expiry` (date32),
`strike_bp` (int32), `is_call` (bool), `multiplier` (int32), `exercise_style` (string).
`option_chain_snapshot` is the flattened `details`/`last_quote`/`last_trade`/`greeks` row.

Keep a `schema_version` in both the proto message and the Arrow schema metadata. A client that
does not recognise the version fails before ingesting half a dataset.

### 5.3 Chunking and limits

- Implemented: `Fetch` pages at the endpoint ceiling (50 000 rows; a requested limit below
  1 000 is raised to it), `Chain` always pages at 250, `Contracts` at 1 000. Small pages are a
  trap: the vendor bills per request, so `limit=1` on a 1 100-contract chain is 1 100 round
  trips.
- `ChainSnapshot` is the lean whole-chain contract (13 columns, one batch) and handles the
  vendor's 250-contract pagination server-side; see `chain-snapshot-rpc.md`.
- Target **2–3 MiB per `Batch`** (≈25k–50k quote rows). That fits under the 4 MiB default receive
  cap in gRPC clients (gRPC-Go and `gRPCClient.jl` both default to 4 MiB); if you would rather not
  split, raise it explicitly on both sides:
  Julia `max_recieve_message_length = 16 * 2^20`, Go `grpc.MaxSendMsgSize(16 << 20)`.
- One batch = one complete IPC stream (schema + one record batch). It costs ~1 KB of repeated
  schema per batch and buys stateless, independently decodable messages.
- Do not compress twice. Leave Arrow uncompressed on loopback/LAN; if the link is WAN, use Arrow
  IPC's own zstd buffer compression and leave gRPC compression off.

### 5.4 Cache and single-flight

This is the real win, and no per-language client can have it:

- key `(dataset, symbols, window, params, schema_version)`;
- cache the encoded Arrow bytes, not the rows — serve the same `[]byte` to every consumer;
- LRU bounded by **bytes** (1–2 GiB), TTL per dataset (chain snapshot 30–60 s intraday, hours
  after the close; historical windows immutable);
- **single-flight**: concurrent identical requests await one vendor call. Today 128 downloader
  workers each hold their own `HTTP.Client` and repeat the same chain page.

### 5.5 Errors

| condition | gRPC status |
|---|---|
| vendor 400/404 | `INVALID_ARGUMENT` / `NOT_FOUND` |
| vendor 429 | `RESOURCE_EXHAUSTED`, with `retry-after` in trailing metadata |
| vendor 5xx / transport | `UNAVAILABLE` (service already retried internally) |
| request deadline | `DEADLINE_EXCEEDED` |
| schema mismatch | `FAILED_PRECONDITION` |
| partial stream (page 7 of 20 failed) | stream ends with `UNAVAILABLE` after 6 batches; `cursor` on the last batch resumes |

The client must treat a stream that ends without a terminal status as incomplete.

### 5.6 Fan-out: snapshots are also published

A chain snapshot is not only a reply; it is an event that two services need at once. The
recorder publishes each capture to RabbitMQ in addition to (or instead of) writing Trino:

- **Exchange** `massive.snapshots`, type `topic`, durable. It is deliberately separate from
  `massive.marketdata`: that exchange carries JSON ticks with a different cadence, and mixing a
  2 MB Arrow body into `options.*` bindings would make every tick consumer filter payload types.
- **Routing key** `options.chain.<UNDERLYING>` (e.g. `options.chain.ABT`). Future datasets can add
  `options.chain_delta.<U>` or `futures.chain.<U>` without touching existing bindings.
- **One message per capture**, not per page: a single Arrow IPC stream containing every row, so a
  consumer never calibrates half a cross-section. AMQP headers carry `dataset`, `underlying`,
  `snapshot_ts_ns`, `rows`, `schema_version`; `MessageId` is `<underlying>-<snapshot_ts_ns>`.
- **Persistence** is on (`DeliveryMode: Persistent`), but an exchange with no bound queue discards
  messages. Start consumers before the recorder; the injector's queue is durable, so a restart
  replays whatever it has not acked.

Consumers use their own durable queues and ack only after their work completes:

| consumer | queue | binding | ack point |
|---|---|---|---|
| surface calibration | `surface.calibration.snapshots` | `options.chain.*` | after the surface is persisted |
| Trino injector | `trino.injector.snapshots` | `options.chain.*` | after the Iceberg commit |

The recorder selects its sink with `RECORDER_SINK=amqp|trino|both` (default `amqp`). `both` is the
transition mode; `trino` keeps the old in-process writer.

---

## 6. Client sketches

### Julia

`gRPCClient.jl` supports a single request / multiple responses through a `Channel`:

```julia
using gRPCClient, ProtoBuf, Arrow

const SVC = gRPCServiceClient{FetchRequest,false,Batch,true}(
    "massive", 9090, "/massive.v1.MassiveData/Fetch";
    deadline = Inf,                       # backfills outlive any sane RPC deadline
    max_recieve_message_length = 16 * 2^20,
)

ch  = Channel{Batch}(8)
req = grpc_async_request(SVC, FetchRequest(; dataset="option_quote",
                                           symbols=["O:ABT260116C00120000"],
                                           start_ns=..., end_ns=...), ch)
for b in ch
    tbl = Arrow.Table(b.arrow_ipc)        # protobuf copies the bytes once; Arrow adds no copy
    # write straight into the tick table / DuckDB; no per-row struct needed
end
grpc_async_await(req)                     # rethrows DEADLINE_EXCEEDED / UNAVAILABLE
```

The message types come from `protojl` (already how `src/connector/mind/protos/gen` is produced).
`Arrow.Table` over the received `Vector{UInt8}` does not copy columns; only touching a column
materialises it.

### .NET

```csharp
using var channel = GrpcChannel.ForAddress("http://massive:9090");
var client = new MassiveData.MassiveDataClient(channel);

using var call = client.Fetch(new FetchRequest { Dataset = "option_quote", /* ... */ });
await foreach (var batch in call.ResponseStream.ReadAllAsync(ct))
{
    using var ms = new MemoryStream(batch.ArrowIpc.ToByteArray());
    using var reader = new ArrowStreamReader(ms);
    var recordBatch = reader.ReadNextRecordBatch();   // columnar, no per-row parse
}
```

`ByteString.ToByteArray()` copies the 2.3 MB batch once; acceptable, and there is no
allocation-free `Stream` wrapper in the BCL. If that matters, interop with
`ReadOnlyMemory<byte>` and a custom stream.

---

## 7. Sizing

- One 50k-row quote page: 2.29 MB Arrow, 50k rows.
- Chain snapshot for ABT: 1 162 contracts, 5 vendor requests at 250/page, 1.24–1.40 s each.
- A whole-chain tick refresh is one request per contract (1 162), ~335k requests/day at a 5-minute
  cadence — **the service must not turn that into an RPC per contract**. Batch by contract list,
  cache, and single-flight.
- Localhost gRPC adds <1 ms per batch; the vendor's 1.2 s page latency is 99% of the wall clock.

**Corollary:** if the client's next action is "store it", do not stream it at all. Have the
service write Parquet/Arrow to R2 (or a shared volume) and return a manifest. The existing tick
loader already writes through DuckDB → Iceberg; a 50 MB RPC per page is pure overhead on that
path. Keep the RPC for interactive/research pulls and the chain snapshot.

---

## 8. Decisions taken

1. **gRPC, not HTTP.** `gRPCClient.jl` and `ProtoBuf.jl` were already dependencies, and
   `grpcurl` with server reflection makes the service debuggable without extra tooling.
2. **Protobuf envelope, Arrow payload.** No row messages, no hand-written FlatBuffers.
3. **The service owns vendor normalisation** (price -> basis points, nullability, flattened
   chain). It does not yet own ET session bounds: Julia passes explicit epoch nanoseconds via
   `MassiveRPC.session_ns`, so holiday/session logic stays in `Fino`.
4. **Bulk path stays on RPC for now.** The R2/manifest variant is still the better answer for
   multi-day backfills; it is deliberately out of scope until the RPC path is in use.
5. **A separate `rpc` binary**, not a second listener in the websocket broker. This kept the
   live fan-in untouched; the two can be merged into one process once the recorder is trusted.
6. **Recorder control is RPC**, not a RabbitMQ command topic — see `recorder.md`.

## 9. Running

```bash
# build
docker build -f docker/Dockerfile.rpc -t massive-rpc:latest .

# run (the service holds the only MASSIVE_API_KEY)
docker run --rm -p 9090:9090 \
  -e MASSIVE_API_KEY=... \
  -e TRINO_URL=http://host.docker.internal:18080 \
  -e SNAPSHOT_TABLE=r2.market.option_quote_snapshot \
  massive-rpc:latest

grpcurl -plaintext localhost:9090 list
grpcurl -plaintext -d '{"underlying":"ABT"}' localhost:9090 massive.v1.MassiveData/Chain
```

Julia:

```julia
using Fino
cl = MassiveRPC.Client("127.0.0.1", 9090)
for tbl in MassiveRPC.chain_tables(cl, "ABT")
    @show length(tbl.symbol)
end
```

## 10. References

- Massive Go client: <https://github.com/massive-com/client-go>
- Arrow columnar format and IPC streaming: <https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format>
- Arrow.jl: <https://arrow.apache.org/julia/>
- Apache Arrow C#: <https://github.com/apache/arrow/tree/main/csharp>
- gRPC in Go: <https://grpc.io/docs/languages/go/>
- Grpc.Net.Client: <https://learn.microsoft.com/aspnet/core/grpc/client>
- gRPCClient.jl: <https://github.com/JuliaComputing/gRPCClient.jl>
- ProtoBuf.jl: <https://github.com/JuliaIO/ProtoBuf.jl>
- cgo pointer passing rules: <https://pkg.go.dev/cmd/cgo#hdr-Passing_pointers>
- Go build modes (`c-shared`): <https://pkg.go.dev/cmd/go#hdr-Build_modes>
- Arrow Flight (for reference; no Julia client): <https://arrow.apache.org/docs/format/Flight.html>
