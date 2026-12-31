# rapid_ingestor

A high-throughput, low-overhead telemetry collector built on
[Seastar](https://seastar.io/) (share-nothing, thread-per-core, zero-copy
I/O). It accepts the Fluent Forward protocol and OTLP/gRPC (traces, metrics,
logs), optionally transforms records through a small compiled pipeline
(`filter`, `route`, `remap`, `sample`, `throttle`), and writes them into
ClickHouse over its native TCP
protocol. See [architecture.md](architecture.md) for the full design
rationale and internals.

## Documentation

- [architecture.md](architecture.md) - goals, principles, data flow, sharding
  model, and protocol/sink internals.
- [config/](config) - full configuration guide (sources, transforms, sinks,
  TLS, credentials, backpressure, persistent spill queue, internal metrics)
  and runnable example configuration files.
- [METRICS.md](METRICS.md) - the full list of supported Prometheus metrics
  and non-Prometheus diagnostics, and how to enable the metrics endpoint.
- [benchmarking.md](benchmarking.md) - benchmarking methodology and results
  against Fluent Bit and Vector.

## Building

Prerequisites (see [install_deps.sh](install_deps.sh) and
[reinstall_absl.sh](reinstall_absl.sh)): a C++20 compiler toolchain, CMake
3.20+, Ninja, Abseil, Protobuf/Abseil built from source (Protobuf 35.0,
bundled as `protobuf-35.0.zip`), and Seastar's own dependencies. The
dependency scripts detect the Linux distribution and use the available
package manager (`apt-get`, `dnf`/`yum`, `pacman`, `zypper`, or `apk`);
unsupported distributions fail with an actionable message. Then:

```sh
./build.sh      # builds Seastar (release, io_uring) + generates protobuf
                # bindings + builds the CMake project
```

or, once Seastar and generated protobuf sources already exist:

```sh
./rebuild.sh    # re-runs cmake --build for an existing Seastar build
```

The main CMake targets are `rapid_ingestor` (the collector itself, built to
`build/bin/rapid_ingestor`), `forward_traffic_gen`, and `otel_traffic_gen`
(standalone load generators), plus the CTest-registered unit tests (run with
`ctest` from `build/`).

Run the collector with a configuration file (see [config/](config)):

```sh
build/bin/rapid_ingestor --config config/examples/01-minimal-forward.json \
  --cpus 0-7
```

`--cpus` and other Seastar runtime options (`--overprovisioned`, `--smp`,
...) are parsed by Seastar's `app_template`; see
[benchmarking/run_vm.sh](benchmarking/run_vm.sh) and
[benchmarking/run_bare_metal.sh](benchmarking/run_bare_metal.sh) for example
launchers.

## Testing

### Run all tests

The top-level [run_all_tests.py](run_all_tests.py) orchestrates the repository
test suites in dependency-safe order:

1. CTest unit/regression tests
2. ClickHouse-free OTLP integration and connection-cleanup test
3. Full TLS/Forward/OTLP, ClickHouse batching, backpressure, and optional
   outage/reconnect system test
4. Transforms, batch-1/batch-2 VRL, ClickHouse exact-count, and Forward route
   system test

Run the default finite suite with:

```sh
python3 run_all_tests.py
```

Useful options include:

```sh
python3 run_all_tests.py \
  --records 100000 \
  --transforms-batches 20 \
  --verbose
```

The existing system-test outage modes can be enabled through the same runner:

```sh
python3 run_all_tests.py --clickhouse-reconnect --duration 120
python3 run_all_tests.py --clickhouse-buffer-test
python3 run_all_tests.py --clickhouse-disk-spill-test
```

Use `--skip-ctest`, `--skip-otel-integration`, `--skip-system`, or
`--skip-transforms` to select suites. Use repeated `--system-arg ARG` or
`--transforms-arg ARG` options to pass an option not exposed directly by the
orchestrator. The default runner fails fast; add `--keep-going` to run all
selected suites and report failures together. Use `--skip-build` when all
collector, generator, and CTest binaries have already been built.

### OTLP integration test

The OTLP traffic generator can be built as the `otel_traffic_gen` CMake
target (or separately using `otel_traffic_gen/build.sh`). It sends one
request at a time per connection and reports a failure if the server does
not return a successful gRPC status.

Generated traces, metrics, and logs include representative extraction fields:
`service.name`, `deployment.environment.name`, trace/span IDs, trace status,
log severity, metric name, and log body.

Collector statistics are printed separately for each labeled listener. Row
counts can lag message counts while ClickHouse batches are being flushed.

After building `rapid_ingestor` and `otel_traffic_gen` in `build/`, run
`python3 tests/otel_integration_test.py` to test traces, metrics, logs,
connection cleanup, and failure handling without a ClickHouse server.

### End-to-end system test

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

### Transforms end-to-end test

The deterministic transforms test requires a running ClickHouse server,
`clickhouse-client`, Fluent Bit, the collector, and both traffic generators.
It drops uniquely named ClickHouse tables before the run, verifies that the
collector creates all configured sink tables, sends finite trace/log/metric
phases, runs Fluent Bit's file-tail Forward output in parallel with the LDAP
OTLP profile, and checks exact independent row counts before dropping the
tables again:

```sh
cmake --build build --target rapid_ingestor
cmake --build otel_traffic_gen --target otel_traffic_gen
python3 tests/transforms_system_test.py
```

Use `--batches N` to change the number of records sent in each phase,
`--fluent-bit PATH` to select the Fluent Bit executable, `--verbose` to print
generator output, or `--keep-tables` to retain the uniquely named tables for
inspection. The test fixture is
[config/examples/11-transforms-test.json](config/examples/11-transforms-test.json);
the production-style example remains
[config/examples/11-transforms.json](config/examples/11-transforms.json).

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

## Configuration

The collector accepts a legacy flat-array configuration and a named,
Vector-style graph configuration (`sources` / `transforms` / `sinks` wired
together with `inputs` references). It supports Fluent Forward and
OpenTelemetry/gRPC sources, synchronous Vector-style transforms (`filter`,
`route`, `remap`, `sample`, `throttle`) driven by a compiled subset of VRL, a
ClickHouse sink with single-column and multi-column serialization modes,
TLS/mutual TLS, credential injection, byte-based backpressure/batching, a
persistent on-disk spill queue, and an opt-in internal metrics +
Prometheus-exporter pair. Configuration loading validates component IDs,
references, cycles, and deterministic topological ordering before any
listener starts.

OTLP records retain their complete resource payload while exposing selected
fields such as `service.name`, `environment`, `trace_id`, `span_id`, `status`,
`severity`, `metric_name`, and `log_body` for routing and ClickHouse columns.
Use `rapid_ingestor validate-config <path>` to validate a file without
starting listeners.

See [config/README.md](config/README.md) for the complete field-by-field
guide and [config/examples/](config/examples) for runnable example files
covering each feature.

Runtime routing is built from a dynamically constructed but compiled
execution plan: each node stores a preselected process function and opaque
component state, dispatching through prebuilt numeric edges (tagged edges
indexed into `tag -> edge-index` buckets, untagged edges in a separate
bucket) instead of scanning every outgoing edge, virtual calls, futures, or
per-record heap allocation. Component factories own runtime state and expose
lifecycle, backpressure, and statistics callbacks through opaque instances;
adding another sink or transform requires registering its factory and
callbacks rather than modifying the execution plan.
