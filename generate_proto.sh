#!/bin/bash
set -e

rm -rf generated && mkdir -p generated

protoc_bin=${PROTOC_BIN:-$(command -v protoc || true)}
if [ -z "$protoc_bin" ] || [ ! -x "$protoc_bin" ]; then
	echo "protoc was not found; run ./reinstall_protoc.sh or set PROTOC_BIN." >&2
	exit 1
fi

"$protoc_bin" \
  -I ./opentelemetry-proto \
  --cpp_out=generated \
  ./opentelemetry-proto/opentelemetry/proto/common/v1/common.proto \
  ./opentelemetry-proto/opentelemetry/proto/resource/v1/resource.proto \
  ./opentelemetry-proto/opentelemetry/proto/trace/v1/trace.proto \
  ./opentelemetry-proto/opentelemetry/proto/metrics/v1/metrics.proto \
  ./opentelemetry-proto/opentelemetry/proto/logs/v1/logs.proto \
  ./opentelemetry-proto/opentelemetry/proto/collector/trace/v1/trace_service.proto \
  ./opentelemetry-proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto \
  ./opentelemetry-proto/opentelemetry/proto/collector/logs/v1/logs_service.proto
