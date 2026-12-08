#!/bin/bash
# Example: 4 cores x 8 connections, 20 entries/batch, unbounded rate, against
# the TCP listener from benchmarking/config.json.
ulimit -n 65535
#./bin/forward_traffic_gen --host 127.0.0.1 --port 24224 -c 8 \
#    --connections 8 --entries-per-batch 20 --fields 6 --field-size 24 "$@"
./bin/forward_traffic_gen --host 127.0.0.1 --port 24225 \
    --connections 8 --entries-per-batch 20 --status-values error,ok --batches 0 \
    --tls-server-name 127.0.0.1 \
    --trusted ../benchmarking/mtls_ca.crt \
    --certificate ../benchmarking/mtls_client.crt \
    --key ../benchmarking/mtls_client.key --cpus 14-15 "$@"
