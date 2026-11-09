# ChainSnapshot RPC — the lean option-chain contract

One call returns the **entire** option chain for an underlying as a single Arrow
table. The vendor serves `/v3/snapshot/options/{underlying}` at a maximum of 250
contracts per page with a `next_url` cursor; the service walks every page and
returns one batch, so neither Julia nor .NET implements pagination.

- gRPC method: `massive.v1.MassiveData/ChainSnapshot`
- request: `ChainSnapshotRequest { string underlying = 1; string schema_version = 2; }`
- response: `stream Batch`, currently exactly one `Batch`
- server cache: 30 s per underlying (`CHAIN_CACHE_TTL`), shared by concurrent callers

## Columns (Arrow IPC, one row per contract)

| column | Arrow type | unit / meaning |
|---|---|---|
| `snapshot_ts_ns` | int64 | server clock at capture, epoch ns |
| `symbol` | string | `details.ticker` (`O:SPY...`) |
| `expiry` | date32 | `details.expiration_date` |
| `strike_bp` | int32 | strike × 10 000 |
| `contract_type` | string | `call` / `put` |
| `bid_price_bp` | int32 | `last_quote.bid` × 10 000 |
| `bid_size` | int32 | `last_quote.bid_size` |
| `ask_price_bp` | int32 | `last_quote.ask` × 10 000 |
| `ask_size` | int32 | `last_quote.ask_size` |
| `quote_ts_ns` | int64 | `last_quote.last_updated`, epoch ns |
| `underlying_ticker` | string | `underlying_asset.ticker` |
| `underlying_price_bp` | int32 | `underlying_asset.price` × 10 000 |
| `underlying_ts_ns` | int64 | `underlying_asset.last_updated`, epoch ns |

Prices are integer basis points everywhere (`$157.79` → `1577900`). Timestamps are
epoch nanoseconds. Nullable columns are nullable in Arrow; a missing book is
`null`, not zero.

`expiry`, `strike_bp` and `contract_type` are included even though they are
derivable from the OSI ticker — every consumer would otherwise parse the symbol
again. If you need greeks, implied volatility, open interest or break-even (the
calibration path), use `MassiveData/Chain`, which is the superset.

## Julia

```julia
using Fino, Tables
cl = MassiveRPC.Client("127.0.0.1", 9090)

t = MassiveRPC.chain_snapshot_tables(cl, "SPY")[1]   # one table
t.symbol                 # Vector{String}
t.bid_price_bp           # Vector{Union{Missing,Int32}}
t.underlying_price_bp[1] # spot in bp
t.underlying_ts_ns[1]    # underlying quote time in ns
```

`chain_snapshot(f, cl, underlying) do tbl ... end` is the streaming form.

## .NET

Generate the stubs from the same proto (`Grpc.Tools` for the service,
`protoc --csharp_out` for the messages), then:

```csharp
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Grpc.Net.Client;
using Massive.V1;

using var channel = GrpcChannel.ForAddress("http://massive:9090");
var client = new MassiveData.MassiveDataClient(channel);

using var call = client.ChainSnapshot(new ChainSnapshotRequest { Underlying = "SPY" });
await foreach (var batch in call.ResponseStream.ReadAllAsync(ct))
{
    using var ms = new MemoryStream(batch.ArrowIpc.ToByteArray());
    using var reader = new ArrowStreamReader(ms);
    var rec = reader.ReadNextRecordBatch();

    var symbols = (StringArray)rec.Column(rec.Schema.GetFieldIndex("symbol"));
    var bids    = (Int32Array)rec.Column(rec.Schema.GetFieldIndex("bid_price_bp"));
    var spot    = (Int32Array)rec.Column(rec.Schema.GetFieldIndex("underlying_price_bp"));

    for (int i = 0; i < rec.Length; i++)
        Console.WriteLine($"{symbols.GetString(i)} bid={bids.Values[i]} spot={spot.Values[i]}");
}
```

`ToByteArray()` copies the batch once (~230 KB for 2,466 contracts); Apache.Arrow
does not expose a zero-copy `Stream` over a `ByteString`.

## Verified

PLTR, live vendor fetch: 2,466 contracts across 10 vendor pages, **one** Arrow
batch of ~230 KB, 3.3 s including the vendor round trips. Julia reads 2,466 rows
and 13 columns with `underlying_ticker = "PLTR"`, `underlying_price_bp = 1731000`
($173.10), and per-row quote timestamps.
