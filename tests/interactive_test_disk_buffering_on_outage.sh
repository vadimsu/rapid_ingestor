#!/bin/bash
sudo python3 tests/system_test.py   --forward-port 24224   --forward-tls-port 24225   --otel-port 8888   --otel-tls-port 8889   --metrics-port 9090  --duration 60 --wait-for-drain --clickhouse-disk-spill-test
