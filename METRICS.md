# Supported metrics

This describes everything exposed at the Prometheus `/metrics` endpoint when
`internal_metrics` + `prometheus_exporter` are configured (see
[config/README.md](config/README.md#internal_metrics-source) for how to turn
it on), plus the non-Prometheus diagnostic output that's always printed.

## Enabling the endpoint

```json
{
  "sources": {
    "internal": {
      "type": "internal_metrics",
      "collection_interval": 15,
      "include": [],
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

```sh
curl http://127.0.0.1:9090/metrics
```

Both components are singletons (at most one of each) and must be configured
together - one without the other fails configuration loading. See
[config/examples/08-internal-metrics-prometheus.json](config/examples/08-internal-metrics-prometheus.json)
for a complete runnable config.

## Pipeline component metrics

These are the metrics `rapid_ingestor` itself defines, one pair per pipeline
component (source, transform, or sink) that passes the `internal_metrics`
`include`/`exclude` filter. Every metric is exported with Seastar's standard
prefix (`rapid_ingestor`, set in `src/rapid_ingestor.cc`) and its own
automatic per-shard `shard` label, so each series looks like:

```
rapid_ingestor_component_<component-id>_dispatched_total{shard="0"} 42
```

| Metric | Type | Registered on | Description |
|---|---|---|---|
| `rapid_ingestor_component_<component-id>_dispatched_total` | counter | every included source, transform, and sink | Records dispatched into that component since process start, on that shard. For a source this is everything it received; for a transform, everything that reached it (whether or not it then passes its own condition downstream); for a sink, everything the sink received for insertion. |
| `rapid_ingestor_component_<component-id>_sink_records_total` | counter | every included **sink** component | Records delivered to that sink. Increments together with, and equals, that sink's own `dispatched_total`. It is always `0` for source and transform components - only `dispatched_total` is meaningful there. |

`<component-id>` is the exact JSON key used for that `sources`/`transforms`/
`sinks` entry (e.g. `otel_in`, `status_router`, `clickhouse_errors`).

Notes on filtering and cardinality:

- `include`/`exclude` match **pipeline component ids** - the JSON keys used
  under `sources`/`transforms`/`sinks` (e.g. `"clickhouse_errors"`), not the
  final `rapid_ingestor_component_..._total` metric name - with a single `*`
  wildcard. An empty `include` means "every component". An excluded
  component does not register any series at all, rather than merely hiding
  them from scrapes.
- `collection_interval` and `shard_label` are parsed and validated today but
  are not yet wired into the counters above: both counters update live as
  records flow (not on a polling interval), and the per-shard label is
  always Seastar's built-in `shard` label regardless of the configured
  `shard_label` value. Treat both fields as reserved for a future release.

## Framework (Seastar) metrics

The same `/metrics` endpoint also exports Seastar's own built-in metrics for
the whole process, unfiltered by `internal_metrics`'s `include`/`exclude`
(that filter only applies to the `component_*` groups above). As of the
vendored Seastar build, the representative groups are:

- `reactor` - poll/task-queue timing, utilization, stalls
- `memory` - allocator statistics
- `scheduler` - per scheduling-group CPU usage
- `io_queue` - disk I/O queue depth/latency
- `smp` - cross-shard messaging
- `httpd` - the metrics HTTP server itself
- `network` - socket/connection counters
- `alien`, `scollectd` - internal plumbing

These names, their exact fields, and their labels are defined by Seastar and
can change between Seastar versions; scrape a running collector's `/metrics`
directly for the authoritative, current list rather than relying on this
summary.

## Non-Prometheus diagnostics

Independently of the metrics endpoint, each listener prints one line to
stdout every second (`src/rapid_ingestor.cc`), regardless of whether
`internal_metrics`/`prometheus_exporter` are configured:

```
Listener 127.0.0.1:24224 (forward) Messages parsed 1234 bytes processed 56789 rows inserted 1200 buffered rows 34 pending bytes 512 fatal errors 0
```

| Field | Meaning |
|---|---|
| `Messages parsed` | Cumulative records fully parsed off the wire for this listener. |
| `bytes processed` | Cumulative bytes consumed by the parser for this listener. |
| `rows inserted` | Cumulative rows the pipeline's sink(s) have inserted. |
| `buffered rows` | Rows currently pending in a sink's in-memory/spill batch. |
| `pending bytes` | Bytes currently held in the parser's unparsed backlog (diagnostic; a generator or client may be stopped mid-message, so this isn't itself a failure signal). |
| `fatal errors` | Connections closed due to a hard admission/parsing limit violation. |

This output is for local debugging and the system test harness
(`tests/system_test.py`); it is not scrapeable and has no corresponding
Prometheus series today.
