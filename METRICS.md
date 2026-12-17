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
| `rapid_ingestor_component_<component-id>_sink_records_total` | counter | every included **sink** component | Records delivered to that sink. |
| `rapid_ingestor_component_<component-id>_messages_received_total` | counter | sources | Messages received/parsed by the source protocol. |
| `rapid_ingestor_component_<component-id>_bytes_received_total` | counter | sources | Payload bytes received by the source. |
| `rapid_ingestor_component_<component-id>_parse_failures_total` | counter | sources | Fatal protocol or parse failures. |
| `rapid_ingestor_component_<component-id>_active_connections` | gauge | sources | Current accepted connections. |
| `rapid_ingestor_component_<component-id>_disconnects_total` | counter | sources | Connections that completed or disconnected. |
| `rapid_ingestor_component_<component-id>_unparsed_bytes` | gauge | sources | Bytes currently retained by the parser while waiting for a complete message. |
| `rapid_ingestor_component_<component-id>_records_received_total` | counter | transforms and routes | Records entering the transform or route. |
| `rapid_ingestor_component_<component-id>_records_matched_total` | counter | transforms | Records matching a filter condition or route branch, remapped successfully, sampled, or admitted by a throttle. |
| `rapid_ingestor_component_<component-id>_records_dropped_total` | counter | transforms | Records rejected by a filter, matching no route with no `_unmatched` consumer, dropped by a remap (including those rerouted to `dropped`), or discarded by a sample or throttle. |
| `rapid_ingestor_component_<component-id>_processing_errors_total` | counter | transforms | Records whose `remap` program failed at runtime, whether dropped or forwarded unmodified. |
| `rapid_ingestor_component_<component-id>_records_emitted_total` | counter | every included component | Records emitted along downstream edges. |
| `rapid_ingestor_component_<component-id>_rows_inserted_total` | counter | ClickHouse sinks | Rows acknowledged by ClickHouse. |
| `rapid_ingestor_component_<component-id>_rows_accepted_total` | counter | ClickHouse sinks | Rows accepted by the sink into its pending buffer. |
| `rapid_ingestor_component_<component-id>_rows_pending` | gauge | ClickHouse sinks | Rows in pending, buffered, or in-flight batches. |
| `rapid_ingestor_component_<component-id>_flush_total` | counter | ClickHouse sinks | Flush attempts. |
| `rapid_ingestor_component_<component-id>_flush_failures_total` | counter | ClickHouse sinks | Flushes whose insert failed. |
| `rapid_ingestor_component_<component-id>_retry_total` | counter | ClickHouse sinks | Reconnect or failed-insert retry attempts. |
| `rapid_ingestor_component_<component-id>_connection_state` | gauge | ClickHouse sinks | `1` when connected, `0` when disconnected. |
| `rapid_ingestor_component_<component-id>_backpressure_state` | gauge | ClickHouse sinks | `1` when the sink is above its pause threshold, otherwise `0`. |
| `rapid_ingestor_component_<component-id>_insert_latency_nanoseconds_total` | counter | ClickHouse sinks | Accumulated wall-clock time spent awaiting ClickHouse inserts. Divide by the corresponding flush count for an approximate mean. |
| `rapid_ingestor_component_<component-id>_backpressure_nanoseconds_total` | counter | ClickHouse sinks | Accumulated wall-clock time spent waiting for sink capacity. |

`<component-id>` is the exact JSON key used for that `sources`/`transforms`/
`sinks` entry (e.g. `otel_in`, `status_router`, `clickhouse_errors`).

Notes on filtering and cardinality:

- `include`/`exclude` match **pipeline component ids** - the JSON keys used
  under `sources`/`transforms`/`sinks` (e.g. `"clickhouse_errors"`), not the
  final `rapid_ingestor_component_..._total` metric name - with a single `*`
  wildcard. An empty `include` means "every component". An excluded
  component does not register any series at all, rather than merely hiding
  them from scrapes.
- Do not set `include` to `"rapid_ingestor_*"` to select the collector's
  metrics. That pattern matches component IDs, and this repository's
  component IDs do not start with `rapid_ingestor_`; it excludes every
  component, so there is no metric for `__name__` to return. Use `[]` for all
  components or, for example, `["clickhouse_fluent_ok_tls"]` to register
  metrics only for that named sink.
- `collection_interval` and `shard_label` are parsed and validated today but
  are not yet wired into the counters above: counters update live as
  records flow (not on a polling interval), and the per-shard label is
  always Seastar's built-in `shard` label regardless of the configured
  `shard_label` value. Treat both fields as reserved for a future release.
- Component counters are shared across input listeners on each shard, so a
  component reached by multiple sources reports their combined record counts.
- Category-specific metrics are registered only for the matching component:
  source metrics are emitted for source IDs, transform metrics for transforms
  and routes, and sink metrics for sink IDs. The generic `dispatched_total`
  and `sink_records_total` counters remain available for compatibility.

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

### Getting only `rapid_ingestor_component_*` metrics

There's no configuration flag that suppresses Seastar's own metrics at the
source - `internal_metrics`'s `include`/`exclude` only controls which
*components* register a `component_*` series in the first place, not which
groups are exported. To get only the pipeline counters, filter at scrape
time instead, using Seastar's built-in `__name__` query parameter (matched
against the metric family name **before** the `rapid_ingestor` prefix is
added, so match on `component_*`, not `rapid_ingestor_component_*`):

```sh
curl 'http://127.0.0.1:9090/metrics?__name__=component_*'
```

A trailing `*` means prefix match (Prometheus URL-encodes a literal `*` as
`%2A`; both forms work). This returns only the `dispatched_total`/
`sink_records_total` series for every registered component and excludes
`reactor`, `memory`, `httpd`, etc. entirely - verified against a running
collector: the unfiltered endpoint returned 223 series, the filtered one
returned only the 8 `component_*` series (one `dispatched_total` +
`sink_records_total` pair per component, per shard).

### Filtering to one specific component

The same `__name__` matching applies to a single component: it must still
be prefixed with `component_`, and because the counter name
(`_dispatched_total`/`_sink_records_total`) is part of the family name, a
query for the bare component id needs a trailing `*` (or you can spell out
the exact series). Given a sink named `clickhouse_fluent_ok_tls`:

```sh
# WRONG - matches nothing: no exact family is just "component_<id>" or "<id>"
curl 'http://127.0.0.1:9090/metrics?__name__=component_clickhouse_fluent_ok_tls'
curl 'http://127.0.0.1:9090/metrics?__name__=clickhouse_fluent_ok_tls'

# RIGHT - prefix match: both counters, all shards, for that one component
curl 'http://127.0.0.1:9090/metrics?__name__=component_clickhouse_fluent_ok_tls*'

# RIGHT - exact match: one specific series
curl 'http://127.0.0.1:9090/metrics?__name__=component_clickhouse_fluent_ok_tls_dispatched_total'
```

The component must also be included when the metrics registry is configured.
For example, the benchmark config's `internal_metrics` source should have
`"include": []` (all components) or
`"include": ["clickhouse_fluent_ok_tls"]` (just this sink) for these queries
to return anything.

If Prometheus itself is doing the scraping (rather than an ad hoc `curl`),
configure the same query parameter on the scrape job:

```yaml
scrape_configs:
  - job_name: rapid_ingestor
    metrics_path: /metrics
    params:
      __name__: ['component_*']
    static_configs:
      - targets: ['127.0.0.1:9090']
```

or, if you'd rather filter after scraping (e.g. to keep Seastar's metrics
under a different job), use `metric_relabel_configs` to drop everything that
isn't `rapid_ingestor_component_*`:

```yaml
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: 'rapid_ingestor_component_.*'
        action: keep
```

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
