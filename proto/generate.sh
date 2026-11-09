#!/usr/bin/env bash
# Regenerates the Go and Julia bindings from proto/massive/v1/massive.proto.
set -euo pipefail
cd "$(dirname "$0")/.."

protoc -I proto \
  --go_out=rpc/gen --go_opt=paths=source_relative \
  --go-grpc_out=rpc/gen --go-grpc_opt=paths=source_relative \
  proto/massive/v1/massive.proto

# Julia: run from the proto directory; protojl rejects absolute proto paths.
if [ -d ../Fino.jl ]; then
  ( cd proto && julia --project=../../Fino.jl -e '
      using ProtoBuf
      protojl("massive/v1/massive.proto", ".", "../../Fino.jl/src/market_data/protos/gen")
    ' )
fi

echo "generated: rpc/gen + Fino.jl/src/market_data/protos/gen"
