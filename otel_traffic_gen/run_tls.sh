#!/bin/bash
set -e

ulimit -n 65535
./bin/otel_traffic_gen \
    --host 127.0.0.1 \
    --port 8889 \
    --signal traces \
    --connections 1 \
    --batches 0 \
    --tls-server-name 127.0.0.1 \
    --trusted ../benchmarking/mtls_ca.crt \
    --certificate ../benchmarking/mtls_client.crt \
    --key ../benchmarking/mtls_client.key \
    "$@"
