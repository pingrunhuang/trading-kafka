#!/usr/bin/env bash
# 与 make proto 相同：编译 proto/*.proto 到 src/trading_kafka/pb/
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p src/trading_kafka/pb
uv run python -m grpc_tools.protoc -I proto --python_out=src/trading_kafka/pb --pyi_out=src/trading_kafka/pb proto/*.proto
touch src/trading_kafka/pb/__init__.py
