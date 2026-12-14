#!/usr/bin/env bash
# Generate Python protobuf/gRPC stubs into backend/roc/v1/
set -euo pipefail
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc -I proto --python_out=backend --grpc_python_out=backend --pyi_out=backend proto/roc/v1/robot.proto
echo "generated: $(ls backend/roc/v1/*_pb2*.py | tr '\n' ' ')"
