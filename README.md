# rapid_ingestor

The OTLP traffic generator can be built as the `otel_traffic_gen` CMake
target (or separately using `otel_traffic_gen/build.sh`). It sends one
request at a time per connection and reports a failure if the server does
not return a successful gRPC status.

Collector statistics are printed separately for each labeled listener. Row
counts can lag message counts while ClickHouse batches are being flushed.

After building `rapid_ingestor` and `otel_traffic_gen` in `build/`, run
`python3 tests/otel_integration_test.py` to test traces, metrics, logs,
connection cleanup, and failure handling without a ClickHouse server.

## End-to-end system test

The full correctness/liveness system test requires a running ClickHouse
server, `clickhouse-client`, `openssl`, and both traffic generators. It
creates temporary mTLS credentials and tables, then exercises:

- Forward and OTLP ingestion, including traces, metrics, and logs
- Plain and mutual-TLS listeners
- Conditional Forward routing into separate ClickHouse tables
- Prometheus metrics export
- Small sink buffers and backpressure limits
- Collector liveness while traffic is flowing

It intentionally does not measure throughput and is not registered with
CTest:

```sh
cmake --build build --target rapid_ingestor
cmake --build forward_traffic_gen
cmake --build otel_traffic_gen
python3 tests/system_test.py
```

The sustained Forward load phase defaults to 10,000 records. Use
`--records N` for a finite load, or `--duration N` to run it for `N` seconds;
these options are mutually exclusive. The duration mode is useful for
observing collector liveness, counters, and memory behavior during a longer
run:

```sh
python3 tests/system_test.py --records 100000
python3 tests/system_test.py --duration 300
```

During the sustained phase, plain Forward, TLS Forward, plain OTLP, and TLS
OTLP traffic generators run concurrently. This keeps all listener paths
active while backpressure and ClickHouse delivery are exercised.

To exercise ClickHouse connection loss and recovery, use the opt-in
reconnection case. The test first runs the configured generator phase to
completion, waits three seconds, and records the row counts. It then stops and
starts the `clickhouse-server` systemd service, waits for ClickHouse to become
queryable, truncates the test tables, and repeats the same generator phase.
This tests reconnection with sink connections still alive after the sources
have stopped. It does not assume an exact row count because ClickHouse
delivery is asynchronous:

```sh
python3 tests/system_test.py --duration 120 --clickhouse-reconnect
```

Use `--clickhouse-buffer-test` to run a dedicated outage case: generators run
for 30 seconds, ClickHouse and the generators are stopped, the test records
the buffered row count, then restarts ClickHouse and verifies that the row
increase after the restart covers the buffered count (without counting rows
already present before the outage), allowing a bounded number of in-flight
inserts committed while ClickHouse is stopping, and that the buffer is emptied.

For persistent buffering across collector restarts, use
`--clickhouse-disk-spill-test`. It uses a temporary spill directory, stops the
collector while ClickHouse is unavailable, restarts both processes, and checks
that recovered batches drain and the spill files become empty. Sink
configurations can enable the reusable persistent queue explicitly with
`spill_path` and `spill_max_bytes`, for example:

```json
{
  "spill_path": "/var/lib/rapid-ingestor/clickhouse.spool",
  "spill_max_bytes": 1073741824
}
```

Records are checksummed and recovered in FIFO order after a collector restart.
The configured path is used as a prefix; the collector creates separate
shard/sink files below that prefix so concurrent shards do not share a queue.
The path must still be dedicated to one collector instance. Delivery remains at-least-once,
so a lost acknowledgement can still result in a duplicate ClickHouse insert.

Each phase reports the inserted row total and the collector's currently
pending parser bytes. Pending bytes are diagnostic because a generator may be
stopped with a partially received message; they are not treated as an
independent failure when ClickHouse row counts are present.
Each phase extracts the final generated record totals from the traffic
generators and reports inserted rows as a percentage of those totals. This
also works for duration phases, where the generated amount depends on runtime
backpressure.

After generators stop, the collector remains running while the test polls
ClickHouse row counts for thirty seconds by default. It prints progress when
the inserted row count changes, including the expected generated total, so
queued collector and ClickHouse sink data can be observed draining. Use
`--drain-seconds N` to change this interval when testing under different load
or storage conditions. Use `--wait-for-drain` instead to keep observing
indefinitely; press Ctrl+C to finish the observation and continue the test.
For finite runs, `--wait-until-expected` finishes the drain as soon as the
collector row count reaches the generated total, while still respecting the
drain timeout as a safety limit.

Prometheus exporter output is not scraped or printed by default. Add
`--print-prometheus` when the exporter payload is needed in the final report.

Traffic-generator progress output is also suppressed by default. Add
`--verbose` (or `-v`) to print generator totals and command output.

The test waits five seconds before stopping ClickHouse and uses a five-second
outage by default. Change the outage duration or service name with
`--clickhouse-outage-seconds N` and `--clickhouse-service NAME`. This option
requires permission to control the service and should not be used against a
shared ClickHouse instance.

Finite loads have a 600-second subprocess timeout by default. Increase or
decrease it with `--load-timeout N`, for example when running one million
records:

```sh
python3 tests/system_test.py --records 1000000 --load-timeout 1800
```

The test uses unique temporary ClickHouse table names and removes them after
the run. Use `--keep-clickhouse-tables` to retain the tables and inspect the
inserted rows after completion; the exact names are printed at startup and in
the final report.

Listener ports are random by default and are printed when the test starts.
Use explicit ports when capturing traffic, for example:

```sh
python3 tests/system_test.py \
  --forward-port 24224 \
  --forward-tls-port 24225 \
  --otel-port 8888 \
  --otel-tls-port 8889 \
  --metrics-port 18123
```

ClickHouse native traffic is sent to the configured native port, normally
`9000`; port `8123` is normally the ClickHouse HTTP interface and must not be
used for the test's Prometheus endpoint when ClickHouse is running.

ClickHouse connection settings can be overridden with
`CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_DATABASE`,
`CLICKHOUSE_USER`, and `CLICKHOUSE_PASSWORD`.

The test runs the collector and traffic generators on CPUs `0-7`, matching
the production invocation used for comparison.

## Pipeline configuration

The collector accepts the legacy array configuration and a named,
Vector-style graph configuration. Named components use `inputs` references;
source output ports for OTLP are `traces`, `metrics`, and `logs`.

```json
{
  "version": 1,
  "sources": {
    "otel_in": {
      "type": "opentelemetry",
      "grpc": { "address": "127.0.0.1:4317" },
      "ports": {
        "traces": "otel.trace"
      }
    }
  },
  "transforms": {
    "keep_errors": {
      "type": "filter",
      "inputs": ["otel_in.traces"]
    }
  },
  "sinks": {
    "clickhouse": {
      "type": "clickhouse",
      "inputs": ["keep_errors"],
      "database_table": "otel"
    }
  }
}
```

Configuration loading validates component IDs, references, cycles, and
deterministic topological ordering. Source-port references are resolved by the
startup component/port registries, so unknown ports fail explicitly when the
runtime plan is compiled. Runtime routing follows the compiled graph and
supports sink fan-out. The synchronous `filter` transform is supported for exact equality predicates
over strings, signed integers, and booleans; other transform types are still
rejected explicitly until their execution semantics are implemented:

```json
{
  "type": "filter",
  "inputs": ["otel_in.traces"],
  "condition": { "field": "severity", "equals": "error" }
}
```

The synchronous `route` transform supports named equality branches. A
matching record is emitted on `route.<branch>`; multiple matching branches
receive the record:

```json
{
  "type": "route",
  "inputs": ["otel_in.traces"],
  "routes": {
    "errors": { "field": "severity", "equals": "error" },
    "normal": { "field": "severity", "equals": "info" }
  }
}
```

Runtime routing is built from a dynamically constructed but compiled
execution plan. Each node stores a preselected process function and opaque
component state; source and pass-through nodes dispatch through prebuilt
numeric edges, while ClickHouse nodes call the existing synchronous sink API
directly. No virtual call, future, per-record heap allocation, or cross-core
handoff is introduced by this component layer.

Component process functions and typed named output ports are supplied by
registries at startup. A source may also declare its port mappings in the
configuration; these are merged into the per-pipeline registry. A port
registration maps a source component type and port name to its runtime tag.

## Internal metrics (MVP)

The process-level metrics endpoint is enabled by configuring exactly one
`internal_metrics` source and exactly one `prometheus_exporter` sink:

```json
{
  "sources": {
    "internal": {
      "type": "internal_metrics",
      "collection_interval": 15,
      "include": ["rapid_ingestor_*"],
      "exclude": [],
      "shard_label": "shard"
    }
  },
  "sinks": {
    "prometheus": {
      "type": "prometheus_exporter",
      "address": "0.0.0.0",
      "port": 9090,
      "path": "/metrics"
    }
  }
}
```

The configuration parser validates cardinality, interval, port, path, and
include/exclude values. The endpoint uses Seastar's Prometheus facilities and exports both Seastar
metrics and per-component pipeline counters (`dispatched_total` and
`sink_records_total`) at `/metrics`. Include/exclude patterns apply to
component IDs and support a single `*` wildcard; excluded components do not
register counters. Seastar currently registers that route at a fixed path; a
configured non-default `path` is preserved and reported at startup, but the
scrape URL remains `/metrics`. The exporter control plane is sharded but binds
one endpoint on shard 0, avoiding one listening socket per shard.
Tagged edges are compiled into `tag -> edge-index` buckets, while
untagged edges use a separate direct bucket. Consequently, a record does not
scan all outgoing edges to find matching ports; adding a new component or
declared port does not require changing the execution-plan base class.

Component factories own runtime state and expose lifecycle, backpressure, and
statistics callbacks through opaque instances. The router does not construct
or manage a concrete sink type; adding another sink requires registering its
factory and callbacks rather than modifying the execution plan.