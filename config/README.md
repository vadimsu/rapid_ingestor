# Configuration guide

This directory documents the `rapid_ingestor` JSON configuration file in full,
and holds runnable example configs under [examples/](examples). See
[architecture.md](/home/vsuraev/rapid_ingestor/architecture.md) for how the
compiled pipeline executes, and
[README.md](/home/vsuraev/rapid_ingestor/README.md) for build/test
instructions.

The collector is started with `--config <path>`:

```sh
bin/rapid_ingestor --config config/examples/01-minimal-forward.json --cpus 0-7
```

Validate a configuration without starting listeners or connecting to
ClickHouse:

```sh
bin/rapid_ingestor validate-config config/examples/01-minimal-forward.json
```

The command exits with status `0` for a valid file and status `2` for a
configuration or schema error.

## Schema versioning and migration

The current configuration schema is version `1`. New configurations may set
the top-level field explicitly:

```json
{ "schema_version": 1 }
```

If `schema_version` is omitted, the file is treated as version `1` for
backward compatibility. Unsupported future versions are rejected before any
listener starts. The legacy flat-array format remains supported as version 1;
new deployments should use the named `sources`/`transforms`/`sinks` format.

There are two configuration styles:

- **Named pipeline (recommended)** - a Vector-style DAG of `sources`,
  `transforms`, and `sinks`, wired together with explicit `inputs`
  references. This is the actively developed and tested format, used by
  every example in this directory and by `tests/system_test.py`.
- **Legacy flat arrays** - the original `sources`/`sinks` array format
  with no `transforms`, no fan-out routing beyond "every sink reads every
  source", and no named references. It predates the pipeline graph and is
  kept only for backward compatibility; see
  [Legacy flat-array format](#legacy-flat-array-format) below.

Configuration is parsed once at startup (`config->read()` in
`src/rapid_ingestor.cc`). Parsing failures (unknown references, cycles,
missing required fields, out-of-range values) throw and abort startup before
any listener is created.

## Table of contents

- [Minimal example](#minimal-example)
- [Sources](#sources)
  - [Common source fields](#common-source-fields)
  - [Forward protocol source](#forward-protocol-source)
  - [OpenTelemetry (OTLP/gRPC) source](#opentelemetry-otlpgrpc-source)
  - [TLS and mutual TLS on sources](#tls-and-mutual-tls-on-sources)
  - [Admission control](#admission-control)
  - [Unix domain sockets](#unix-domain-sockets)
  - [`internal_metrics` source](#internal_metrics-source)
- [Transforms](#transforms)
  - [`filter`](#filter)
  - [`route`](#route)
- [Sinks](#sinks)
  - [Common ClickHouse sink fields](#common-clickhouse-sink-fields)
  - [Credential injection](#credential-injection)
  - [TLS to ClickHouse](#tls-to-clickhouse)
  - [Single-column modes](#single-column-modes)
  - [Multi-column / superset-schema mode](#multi-column--superset-schema-mode)
  - [Backpressure and batching](#backpressure-and-batching)
  - [Persistent spill queue](#persistent-spill-queue)
  - [`prometheus_exporter` sink](#prometheus_exporter-sink)
- [Wiring sources, transforms, and sinks together](#wiring-sources-transforms-and-sinks-together)
- [Legacy flat-array format](#legacy-flat-array-format)
- [Validation summary](#validation-summary)
- [More examples](#more-examples)

## Minimal example

```json
{
  "sources": {
    "forward_in": {
      "type": "fluent_forward",
      "tcp": { "address": "127.0.0.1:24224" }
    }
  },
  "sinks": {
    "clickhouse": {
      "type": "clickhouse",
      "inputs": ["forward_in"],
      "database_table": "events",
      "host": "127.0.0.1",
      "port": 9000,
      "dbname": "default",
      "username": "default",
      "password": "default"
    }
  }
}
```

This starts a plaintext Forward listener on `127.0.0.1:24224` and writes
every received record as flat `key=value` text into ClickHouse's
`default.events` table, in the default (`payload`) column.

## Sources

### Common source fields

| Field | Type | Default | Notes |
|---|---|---|---|
| `type` | string | - | Component type: `fluent_forward` (aliases: `forward`, `fluent`, `tcp`), `opentelemetry` (alias: `otel`), or `internal_metrics` (singleton, see below). |
| `protocol` | string | `type` | Overrides the payload protocol independently of `type`; normally left unset. |
| `transport` | string | `"tcp"` | `"tcp"` or `"tls"`. |
| `tcp.address` / `grpc.address` | `"host:port"` | - | Listen address. Forward sources read `tcp.address`; OTLP sources read `grpc.address`. Both fall back to a top-level `address` field, and then to separate `ip`/`port` fields, if present. |
| `ports` | object | `{}` | Extra `{ "port name": "runtime tag" }` mappings merged into the startup port registry (used for custom source plugins). |
| `max_input_bytes` | integer | `0` | Lifetime byte cap per connection. `0` disables it; leave disabled for long-lived streams and rely on the protocol parser's own limits instead. |
| `max_connections` | integer | `1024` | Per-shard cap on simultaneously accepted connections; `0` disables the cap. Excess connections are closed immediately on accept. |
| `rate_limit_bytes_per_second` | integer | `0` | Per-shard token-bucket input rate limit; `0` is unlimited. |
| `rate_limit_burst_bytes` | integer | `0` | Token-bucket burst size; only meaningful with a non-zero rate limit. |

Every data source becomes a pipeline component identified by its JSON key
(e.g. `"forward_in"`), referenced by `transforms`/`sinks` via `inputs`.

### Forward protocol source

Implements the Fluent Forward protocol (msgpack) in Message, Forward, and
PackedForward wire modes, including gzip-compressed PackedForward blobs.

```json
{
  "type": "fluent_forward",
  "tcp": { "address": "127.0.0.1:24224" },
  "max_input_bytes": 0,
  "max_connections": 1024,
  "rate_limit_bytes_per_second": 104857600,
  "rate_limit_burst_bytes": 16777216
}
```

A Forward source has a single default output port; reference it as the bare
component id (`"inputs": ["forward_in"]`).

### OpenTelemetry (OTLP/gRPC) source

```json
{
  "type": "opentelemetry",
  "grpc": { "address": "127.0.0.1:4317" }
}
```

An OTLP source exposes three named output ports that downstream components
reference as `<id>.<port>`:

| Port | Runtime tag |
|---|---|
| `traces` | `otel.trace` |
| `metrics` | `otel.metrics` |
| `logs` | `otel.log` |

```json
"inputs": ["otel_in.traces"]
```

Each OTLP resource batch is retained losslessly in the `payload` field, while
the pipeline emits one record per span, metric, or log record for routing and
column extraction. Selected fields are exposed as flat fields:

| Field | OTLP source | Notes |
|---|---|---|
| `service.name` | Resource attribute `service.name` | String |
| `environment` | `deployment.environment.name` or `deployment.environment` | String |
| `trace_id` | Span or log record | Lowercase hexadecimal |
| `span_id` | Span or log record | Lowercase hexadecimal |
| `status` | Span status code | `UNSET`, `OK`, or `ERROR` |
| `severity` | Log severity text or number name | Text takes precedence |
| `metric_name` | Metric name | String |
| `log_body` | Log body AnyValue | String or JSON text |

These fields can be used directly by `filter`, `route`, and ClickHouse
multi-column sinks. See
[10-otlp-extracted-fields.json](examples/10-otlp-extracted-fields.json).

### TLS and mutual TLS on sources

Set `transport: "tls"` and supply PEM credentials. `payload_protocol`
(defaulting to `"forward"`) selects which wire protocol runs over the TLS
transport, independently of `type`:

```json
{
  "type": "opentelemetry",
  "payload_protocol": "otel",
  "transport": "tls",
  "grpc": { "address": "127.0.0.1:8889" },
  "certificate": "mtls_server.crt",
  "key": "mtls_server.key",
  "trusted": "mtls_ca.crt"
}
```

- `certificate` and `key` are required together whenever `transport` is
  `"tls"`.
- `trusted` is optional; when present it enables **mutual TLS** and the
  client must present a certificate signed by that trust store.
- PEM credentials are loaded before the listener starts accepting
  connections.

### Admission control

`max_input_bytes`, `max_connections`, `rate_limit_bytes_per_second`, and
`rate_limit_burst_bytes` (documented above) are configured per source and
bound memory/CPU use regardless of what a client declares or sends. See
[`admission_control_test.cc`](/home/vsuraev/rapid_ingestor/tests/admission_control_test.cc)
for the exact enforcement semantics.

### Unix domain sockets

Named/pipeline sources currently only support TCP and TLS transports. Unix
domain sockets are available through the
[legacy flat-array format](#legacy-flat-array-format): set `"port": "0"` and
a filesystem `"path"` instead of `"ip"`/`"port"`; the collector removes any
pre-existing socket file at that path before binding. See
[examples/09-legacy-array-format.json](examples/09-legacy-array-format.json).

### `internal_metrics` source

A singleton source (at most one per configuration) that enables the
process-level metrics endpoint. It must be paired with exactly one
[`prometheus_exporter` sink](#prometheus_exporter-sink); configuring one
without the other fails at startup.

```json
{
  "type": "internal_metrics",
  "collection_interval": 15,
  "include": [],
  "exclude": [],
  "shard_label": "shard"
}
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `collection_interval` | integer seconds | `15` | Must be positive. Parsed and validated, but not yet wired into the counters below, which update live rather than on a poll interval; treat as reserved. |
| `include` | array of strings | `[]` (all) | Patterns matched against pipeline **component ids** (the `sources`/`transforms`/`sinks` JSON keys, e.g. `"clickhouse_*"`), not the final Prometheus metric name. A single trailing/leading `*` wildcard is supported. An empty list means "every component". |
| `exclude` | array of strings | `[]` | Same pattern rules as `include`; excluded components do not register counters at all (not merely hidden from scrapes). |
| `shard_label` | string | `"shard"` | Must not be empty. Parsed and validated, but not yet wired to the exported series: the per-shard label name is always Seastar's built-in `shard`; treat as reserved. |

See [METRICS.md](/home/vsuraev/rapid_ingestor/METRICS.md) for the full list
of metrics this enables and exactly how they're named.

See [Internal metrics](#prometheus_exporter-sink) below for the paired sink
and the exported counter names.

## Transforms

Transforms are named pipeline components with an explicit `type` and one or
more `inputs`. Output is referenced the same way as a source: bare id for the
default output, `<id>.<port>` for a named port.

### `filter`

Synchronous exact-equality predicate over a single field. Supported value
kinds: string, signed integer, boolean.

```json
{
  "type": "filter",
  "inputs": ["otel_in.traces"],
  "condition": { "field": "severity", "equals": "error" }
}
```

A record that doesn't match `condition` is dropped (not forwarded). Other
transform types are rejected explicitly at configuration time until their
execution semantics are implemented.

### `route`

Named equality branches over a single field per branch. Each branch is an
output port `route.<branch>`; a record that matches more than one branch's
condition is emitted on every matching branch (it is not exclusive/first-match).

```json
{
  "type": "route",
  "inputs": ["forward_in"],
  "routes": {
    "errors": { "field": "status", "equals": "error" },
    "ok": { "field": "status", "equals": "ok" }
  }
}
```

```json
"inputs": ["status_router.errors"]
```

## Sinks

### Common ClickHouse sink fields

```json
{
  "type": "clickhouse",
  "inputs": ["forward_in"],
  "database_table": "events",
  "host": "127.0.0.1",
  "port": 9000,
  "dbname": "default",
  "username": "default",
  "password": "default"
}
```

| Field | Aliases | Type | Default | Notes |
|---|---|---|---|---|
| `database_table` | `table` | string | - | Required; the ClickHouse table name. |
| `database_connection` | - | string | - | Free-form label, not used to look up a pooled connection; informational only. |
| `host` | - | string | `"127.0.0.1"` | ClickHouse native-protocol host. |
| `port` | - | integer | `9000` | ClickHouse native-protocol port (`9440` is the conventional TLS port). |
| `dbname` | `database` | string | `"default"` | ClickHouse database name. |
| `username` | `user` | string | `"default"` | See [Credential injection](#credential-injection) for non-literal alternatives. |
| `password` | - | string | `""` | Same as above. |

Exactly one `ClickHouseSink` instance is created and connected **per shard**
(its own TCP connection, its own pending batch); sinks are never shared
across shards.

### Credential injection

Avoid secret values in the configuration file itself:

```json
{
  "username_env": "CLICKHOUSE_USERNAME",
  "password_env": "CLICKHOUSE_PASSWORD"
}
```

```json
{
  "username_file": "/run/secrets/clickhouse_username",
  "password_file": "/run/secrets/clickhouse_password"
}
```

- `username_env`/`password_env` read the named process environment variable;
  a missing variable fails configuration startup.
- `username_file`/`password_file` read a mounted secret file and strip
  trailing `\n`/`\r`; an unreadable file fails configuration startup.
- For each credential, the `_env` and `_file` forms are mutually exclusive.
  Leaving both unset keeps the literal `username`/`password` value (or its
  default).

### TLS to ClickHouse

```json
{
  "tls": true,
  "port": 9440,
  "tls_ca": "mtls_ca.crt",
  "tls_cert": "mtls_client.crt",
  "tls_key": "mtls_client.key",
  "tls_server_name": "127.0.0.1"
}
```

| Field | Aliases | Default | Notes |
|---|---|---|---|
| `tls` | - | `false` | Enables native-protocol TLS; use the secure port (normally `9440`). |
| `tls_ca` | `ca` | - | Trusted CA bundle. |
| `tls_cert` / `tls_key` | - | - | Optional client credentials for mutual TLS; must be supplied together. |
| `tls_server_name` | - | configured `host` | Overrides the hostname used for certificate verification. |

### Single-column modes

The default insertion mode serializes the whole record into one plain
`String` column (`target_column`, default `"payload"`) and lets ClickHouse
DDL project it server-side via a `MATERIALIZED` column, instead of hand-
rolling native-wire encoders for `Map`/`Variant`/`Dynamic`/`JSON` types.

| `mode` | Column contents | Added projection |
|---|---|---|
| `raw_text` (default) | flat `key=value,key2=value2` text; nested maps as `{k=v;k2=v2}` | none |
| `tag_map` | JSON object text | `fields Map(String, String) MATERIALIZED JSONExtract(<target_column>, 'Map(String, String)')` |
| `dynamic` | JSON object text | `fields Map(String, Variant(String, Int64, Float64, UInt8)) MATERIALIZED JSONExtract(...)` (ClickHouse 24.8+, needs `allow_experimental_variant_type`) |
| `json` | JSON object text | `doc JSON MATERIALIZED <target_column>` (ClickHouse 24.8+, needs `allow_experimental_json_type`) |

```json
{
  "mode": "tag_map",
  "target_column": "doc",
  "encoding": "json"
}
```

- `target_column` (default `"payload"`) renames the plain column.
- `encoding` (`"text"` | `"json"`) overrides the text format independently
  of `mode`; it defaults to `"text"` for `raw_text` and `"json"` otherwise.

### Multi-column / superset-schema mode

Set a non-empty `columns` array to treat the incoming record as a superset
of an explicit column schema. The sink creates the landing table directly
from this schema (`CREATE TABLE ... ORDER BY tuple()`) instead of a single
payload column:

```json
{
  "columns": [
    { "source": "level", "target_column": "level", "type": "string" },
    { "source": "duration_ms", "target_column": "duration_ms", "type": "int64" },
    { "source": "success", "target_column": "ok", "type": "bool" },
    { "source": "ctx", "target_column": "context_json", "type": "string", "encoding": "json" }
  ]
}
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `source` | string | - | Field name looked up in the incoming record. |
| `target_column` | string | `source` | ClickHouse column name; omit for no aliasing. |
| `type` | string | `"string"` | `"string"` \| `"int64"` \| `"bool"`. |
| `encoding` | string | `"json"` | Only applies to `"string"` columns; controls how a non-string field value is coerced to text (`"text"` \| `"json"`). |

On every insert, exactly one value is written per configured column to keep
row alignment: a missing field or a type mismatch writes that type's zero
value (empty string / `0` / `false`). Extra record fields not present in the
schema are ignored.

### Backpressure and batching

```json
{
  "max_batch_bytes": 10485760,
  "backpressure_pause_bytes": 8388608,
  "backpressure_resume_bytes": 4194304,
  "insert_timeout_seconds": 5
}
```

| Field | Default | Notes |
|---|---|---|
| `max_batch_bytes` | `10 MiB` | Pending-batch byte threshold that triggers an immediate flush. A 1-second periodic timer also flushes regardless of size. |
| `backpressure_pause_bytes` | `8 MiB` | Pending (unflushed) bytes at which the sink signals upstream backpressure. |
| `backpressure_resume_bytes` | `4 MiB` | Pending bytes at which backpressure is released. |
| `insert_timeout_seconds` | `5` | Client-side deadline for a single `insertRows()` call. If ClickHouse doesn't acknowledge a batch within this many seconds, the sink logs `insert into '<table>' failed: timedout; connection lost`, closes the connection, and reconnects with exponential backoff - the batch itself is kept and retried. Set to `0` to disable the deadline and wait indefinitely; raise it if large batches/TLS/a loaded ClickHouse server routinely need more than the default 5s to acknowledge an insert. |

Row-count batching knobs (e.g. `max_rows_per_insert`, `max_batch_rows`,
`backpressure_pause_rows`/`backpressure_resume_rows`) are **not** implemented
by the current sink; only the byte-based fields above take effect. A failed
insert is logged and retried from the pending/spilled batch; delivery is
at-least-once, so a lost acknowledgement can still produce a duplicate row.

### Persistent spill queue

An optional durable, checksummed, FIFO on-disk queue used when ClickHouse is
unreachable or the collector restarts while batches are still pending:

```json
{
  "spill_path": "/var/lib/rapid-ingestor/clickhouse.spool",
  "spill_max_bytes": 1073741824
}
```

- An empty `spill_path` (the default) preserves in-memory-only behavior:
  batches that fail to insert are dropped rather than queued to disk.
- `spill_max_bytes` caps the on-disk queue size; `0` defaults to
  `max_batch_bytes * 16`.
- The configured path is a **prefix**: the collector creates separate
  shard/sink files below it, so concurrent shards never share a queue file.
  The path must still be dedicated to one collector instance.
- Records are recovered in FIFO order after a restart; delivery remains
  at-least-once.

### `prometheus_exporter` sink

A singleton sink (at most one per configuration) that exposes process and
pipeline metrics. Must be paired with exactly one
[`internal_metrics` source](#internal_metrics-source).

```json
{
  "type": "prometheus_exporter",
  "address": "0.0.0.0",
  "port": 9090,
  "path": "/metrics"
}
```

| Field | Default | Notes |
|---|---|---|
| `address` | `"127.0.0.1"` | Must not be empty. |
| `port` | `9090` | Must be non-zero. |
| `path` | `"/metrics"` | Must start with `/`. Seastar currently registers its built-in metrics route at a fixed `/metrics`; a configured non-default `path` is preserved and reported at startup, but the scrape URL remains `/metrics`. |

The endpoint binds one listening socket on shard 0 (not one per shard) and
exports both Seastar's own metrics and per-component pipeline counters
(`dispatched_total`, `sink_records_total`), each with Seastar's standard
per-shard `shard` label. `internal_metrics`'s `include`/`exclude` patterns
apply to these pipeline component counters; see
[METRICS.md](/home/vsuraev/rapid_ingestor/METRICS.md) for the full list and
naming scheme.

## Wiring sources, transforms, and sinks together

```json
{
  "version": 1,
  "sources": {
    "otel_in": {
      "type": "opentelemetry",
      "grpc": { "address": "127.0.0.1:4317" }
    },
    "forward_in": {
      "type": "fluent_forward",
      "tcp": { "address": "127.0.0.1:24224" }
    }
  },
  "transforms": {
    "status_router": {
      "type": "route",
      "inputs": ["forward_in"],
      "routes": {
        "errors": { "field": "status", "equals": "error" },
        "ok": { "field": "status", "equals": "ok" }
      }
    }
  },
  "sinks": {
    "clickhouse_otel": {
      "type": "clickhouse",
      "inputs": ["otel_in.traces"],
      "database_table": "otel",
      "host": "127.0.0.1",
      "port": 9000
    },
    "clickhouse_errors": {
      "type": "clickhouse",
      "inputs": ["status_router.errors"],
      "database_table": "events_errors",
      "host": "127.0.0.1",
      "port": 9000
    },
    "clickhouse_ok": {
      "type": "clickhouse",
      "inputs": ["status_router.ok"],
      "database_table": "events_ok",
      "host": "127.0.0.1",
      "port": 9000
    }
  }
}
```

- Component IDs are the JSON object keys; they must be unique across
  `sources`, `transforms`, and `sinks`.
- `inputs` references either a bare component id (default output) or
  `<id>.<port>` (named output).
- A sink can be fed by multiple `inputs`, and a single source/transform
  output can feed multiple sinks (fan-out).
- Sinks cannot be used as another component's `inputs`.
- The compiled execution plan dispatches through prebuilt numeric edges, not
  virtual calls or per-record allocation; see
  [architecture.md](/home/vsuraev/rapid_ingestor/architecture.md).

## Legacy flat-array format

Predates named components; every sink reads from every source and there is
no `transforms` support. Each array entry is a plain object with the same
underlying fields described above, using flat names (`protocol`, `ip`,
`port`, `path`, ... for sources; `database_type`, `database_table`, ... for
sinks):

```json
{
  "sources": [
    {
      "protocol": "forward",
      "ip": "127.0.0.1",
      "port": "24224",
      "max_input_bytes": 0,
      "max_connections": 1024,
      "rate_limit_bytes_per_second": 104857600,
      "rate_limit_burst_bytes": 16777216
    }
  ],
  "sinks": [
    {
      "database_type": "clickhouse",
      "database_table": "events",
      "host": "127.0.0.1",
      "port": 9000,
      "dbname": "default",
      "username": "default",
      "password": "default"
    }
  ]
}
```

Unlike the named format, the legacy array parser does not normalize
`protocol` values, so it must be the exact literal `forward` or `otel`
(lower-case) to dispatch correctly. Use this format mainly for its one
feature the named format doesn't have yet: Unix domain socket sources (set
`"port": "0"` and a `"path"` instead of `"ip"`/`"port"`).

New deployments should prefer the named pipeline format; it is the only
format that supports `transforms`, multi-sink fan-out, `internal_metrics`,
and `prometheus_exporter`.

## Validation summary

Configuration loading rejects, at startup, before any listener is created:

- Unknown or duplicate component ids.
- `inputs` referencing an undefined component, an undefined named port, or a
  sink (sinks cannot be used as inputs).
- Cycles in the component graph.
- More than one `internal_metrics` source or `prometheus_exporter` sink, or
  exactly one of the pair without the other.
- Out-of-range ports, empty required strings, and type-mismatched fields
  (e.g. a non-numeric `collection_interval`).
- Mutually exclusive credential fields (`*_env` and `*_file` set together),
  a missing referenced environment variable, or an unreadable credential
  file.
- A TLS-transport source without both `certificate` and `key`.
- A missing, non-positive, or unsupported top-level `schema_version`.
- Named component errors include their component path, for example
  `sources.otlp_in: ...`, `transforms.errors: ...`, or
  `sinks.traces: ...`.

## More examples

See [examples/](examples) for complete, runnable configuration files
covering each feature above, and
[/home/vsuraev/rapid_ingestor/benchmarking](/home/vsuraev/rapid_ingestor/benchmarking)
for the configs used by the throughput benchmarking scripts.
