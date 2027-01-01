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
  - [Conditions](#conditions)
  - [`filter`](#filter)
  - [`route`](#route)
  - [`remap`](#remap)
  - [`sample`](#sample)
  - [`throttle`](#throttle)
  - [VRL subset reference](#vrl-subset-reference)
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

The built-in transforms follow the Vector transforms of the same name:

| Type | Purpose | Named ports |
|---|---|---|
| [`filter`](#filter) | Keep records that match a condition. | - |
| [`route`](#route) | Split a stream by named conditions. | one per route, `_unmatched` |
| [`remap`](#remap) | Rename, add, remove, convert, and project fields. | `dropped` |
| [`sample`](#sample) | Keep 1 in N records, or a ratio of them. | - |
| [`throttle`](#throttle) | Rate-limit records, optionally per key. | - |

Conditions and `remap` programs are written in a subset of the
[Vector Remap Language](https://vector.dev/docs/reference/vrl/) (VRL). Each is
compiled once per shard when the pipeline starts, and compile errors are
reported by `validate-config` with the component path and source position:

```text
configuration invalid: transforms.shape: source: VRL error at line 2, column 9: function 'parse_grok' is not supported
```

Transforms run synchronously on the shard that received the record and do not
copy field values. A value read from a record stays a view into the receive
buffer; only values a program creates (a converted number, a concatenated
string, or a parsed map/array) are written to a per-transform scratch buffer
that is reused for every record. The parsing functions may also use temporary
decoder storage while constructing their result.

### Conditions

`filter`, `route`, and the `exclude` option of `sample` and `throttle` take a
condition, in any of three forms:

```json
"condition": ".status != \"error\" && exists(.trace_id)"
```

```json
"condition": { "type": "vrl", "source": ".attempts >= 3" }
```

```json
"condition": { "field": "status", "not_equals": "error" }
```

The first two are VRL and are what Vector accepts. The third is a declarative
predicate for simple cases; it compiles to the same program.

A condition matches when it evaluates to boolean `true`. A missing field
reads as `null`. A runtime error (for example ordering a string against a
number) or a non-boolean result is not a match.

Declarative predicate keys:

| Key | Value | Matches when |
|---|---|---|
| `field` | string | Names the top-level field the operators below test. Taken literally: `"service.name"` is one field, not a nested path. |
| `equals` | string, number, boolean | The field has this value. Integers and floats compare numerically. |
| `not_equals` | string, number, boolean | The field does not have this value, or is missing. |
| `greater_than`, `greater_or_equal`, `less_than`, `less_or_equal` | number or string | The field is a number (or string) ordered accordingly. A field of another type does not match. |
| `exists` | boolean | The field is present (`true`) or absent (`false`). |
| `all` | array of predicates | Every predicate matches. |
| `any` | array of predicates | At least one predicate matches. |
| `not` | predicate | The predicate does not match. |

Several operators in one object must all hold:

```json
{ "field": "attempts", "greater_than": 1, "less_or_equal": 5 }
```

```json
{
  "any": [
    { "field": "status", "equals": "error" },
    { "all": [
      { "field": "duration_ms", "greater_or_equal": 1000 },
      { "field": "trace_id", "exists": true }
    ] }
  ]
}
```

### `filter`

Forwards the records that match `condition` and drops the rest.

```json
{
  "type": "filter",
  "inputs": ["otel_in.logs"],
  "condition": ".severity != \"DEBUG\" && .\"service.name\" == \"checkout\""
}
```

### `route`

Splits a stream into named outputs. Each route is a condition and an output
port `<id>.<route>`. A record is emitted on every route it matches (routes
are not exclusive).

```json
{
  "type": "route",
  "inputs": ["forward_in"],
  "route": {
    "errors": ".status == \"error\"",
    "slow": ".duration_ms > 1000"
  }
}
```

```json
"inputs": ["status_router.errors"]
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `route` | object | - | Required. Route name to condition. `routes` is accepted as an alias. The names `_unmatched` and `_default` are reserved. |
| `reroute_unmatched` | boolean | `true` | Send records that match no route to `<id>._unmatched`. When `false`, or when nothing consumes that port, they are dropped. |

`<id>._unmatched` is the default route:

```json
"inputs": ["status_router._unmatched"]
```

A consumer that names the bare transform id (`"inputs": ["status_router"]`)
receives every record that matched at least one route, once per match; it
does not receive unmatched records.

### `remap`

Runs a VRL program against each record. This is how fields are renamed,
added, removed, converted, and projected.

```json
{
  "type": "remap",
  "inputs": ["otel_in.traces"],
  "source": ".service = del(.\"service.name\")\n.duration_ms = to_int!(.duration_ms)\ndel(.payload)",
  "drop_on_error": true,
  "reroute_dropped": true
}
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `source` | string | - | Required. The VRL program. |
| `drop_on_error` | boolean | `false` | What to do with a record whose program fails at runtime: `false` forwards the original, unmodified record; `true` drops it. |
| `drop_on_abort` | boolean | `true` | What to do with a record whose program runs `abort`: `true` drops it; `false` forwards the original, unmodified record. |
| `reroute_dropped` | boolean | `false` | Send dropped records, unmodified, to `<id>.dropped` instead of discarding them. |

Common operations:

| Operation | VRL |
|---|---|
| Rename a field | `.service = del(."service.name")` |
| Add or overwrite a field | `.environment = "production"` |
| Remove a field | `del(.payload)` |
| Keep only listed fields (projection) | `. = {"status": .status, "trace_id": .trace_id}` |
| Convert a type | `.attempts = to_int!(.attempts)` |
| Convert with a fallback | `.attempts = to_int(.attempts) ?? 0` |
| Conditional change | `if .status == "ERROR" { .priority = 1 } else { .priority = 5 }` |
| Drop a record | `if .severity == "DEBUG" { abort }` |

A rename keeps the field in its position, and a projection emits fields in
the order they are written, so column order in `raw_text` output is
predictable. A field projected from a missing source is present with a null
value.

### `sample`

Forwards a fraction of the records.

```json
{
  "type": "sample",
  "inputs": ["otel_in.traces"],
  "rate": 10,
  "key_field": "trace_id",
  "exclude": ".status == \"ERROR\""
}
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `rate` | integer | - | Forward 1 out of every `rate` records. Exactly one of `rate` or `ratio` is required. |
| `ratio` | number | - | Forward this fraction of records, greater than `0` and at most `1`. |
| `key_field` | string | - | Top-level field whose value decides the outcome. Records with the same value are all kept or all dropped, so a whole trace is sampled together; `rate`/`ratio` then applies to distinct values. Records without the field are sampled independently. |
| `sample_rate_key` | string | `"sample_rate"` | Field added to forwarded records holding the rate or ratio as a string. Set to `""` to add nothing. |
| `exclude` | condition | - | Records matching it are always forwarded, without the `sample_rate_key` field. |

The key decision is a fixed hash of the value, so every shard and every
`rapid_ingestor` instance keeps the same keys.

### `throttle`

Rate-limits records with a token bucket that holds `threshold` records and
refills continuously over `window_secs`.

```json
{
  "type": "throttle",
  "inputs": ["forward_in"],
  "threshold": 1000,
  "window_secs": 1,
  "key_field": "{{ service }}"
}
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `threshold` | integer | - | Required. Records allowed per window. |
| `window_secs` | number | - | Required. Window length in seconds; may be fractional. |
| `key_field` | string template | - | Groups records into independently limited buckets. `{{ field }}` is replaced by that top-level field's value; other text is literal. Records missing a referenced field share one bucket. |
| `exclude` | condition | - | Records matching it are never limited. |

Like the source `rate_limit_bytes_per_second`, the limit is enforced
independently on each shard: with `N` shards receiving traffic for a key, up
to `N * threshold` records per window can pass.

### VRL subset and Vector compatibility

`rapid_ingestor` implements a deliberately small, compiled subset of the
[Vector Remap Language (VRL)](https://vector.dev/docs/reference/vrl/).
The tables below are the authoritative list for this implementation. A
function or construct in Vector's reference that is not listed as supported
here is rejected during VRL compilation; this is not a promise that the
full Vector language is accepted.

#### Supported language features

| Feature | Supported form | Restrictions in `rapid_ingestor` |
|---|---|---|
| Event fields | `.status`, `."service.name"`, `.kubernetes.namespace` | Fields stored in the event are top-level. Nested maps can be read and mutated; mutations rebuild the affected container. |
| Array reads | `.scopeMetrics[0].metrics[0]` | Numeric, non-negative indexes only. Indexed mutations rebuild the affected array. |
| Local variables | `payload = parse_json!(.payload)` | Locals are scoped to one program execution and never become event fields. Nested local assignment is not supported. |
| Literals | Strings, raw strings, integers, floats, booleans, `null`, arrays, objects | Array/object literals are encoded into the transform arena. |
| Comparisons | `==`, `!=`, `<`, `<=`, `>`, `>=` | Ordering requires two numbers or two strings. Integers and floats compare numerically. |
| Logic | `&&`, `\|\|`, `!` | `&&`, `\|\|`, and `!` require boolean operands. |
| Arithmetic | `+`, `-`, `*`, `/` | `+` adds numbers or concatenates strings. `/` always returns a float and fails on division by zero. |
| Error coalescing | `to_int(.n) ?? 0` | `null` and `false` on the left cause the right side to be evaluated. Runtime errors are also recoverable by `??`. |
| Assignment | `.field = expression`, `.nested.field = expression` | Top-level and nested mutations are supported; nested mutations rebuild the affected container. |
| Root assignment | `. = { "key": expression, ... }` | Replaces the event with the listed fields; the root cannot be read as an expression. |
| Object merge | `left \| right`, `. \|= right` | Both operands must be maps. Merge is shallow and right-hand keys win. `\|=` supports the event root or a top-level map field. |
| Conditionals | `if condition { ... } else { ... }` | Conditions must evaluate to boolean. |
| Blocks | `{ ...; ... }` | Statements return the value of the last expression. |
| Abort | `abort` | `remap.drop_on_abort` controls whether the original record is dropped or forwarded. |
| Separators | Newlines or `;` | Both separate statements. |
| Comments | `# comment` | Comments continue to the end of the line. |
| Function calls | Positional and named arguments | Optional arguments can be supplied by name. The parser supports up to eight function arguments. |

Operator precedence, from lowest to highest, is:
`??`, object merge (`|`), `&&`/`||`, equality, ordering, `+`/`-`,
`*`/`/`, and `!`. `&&` and `||` share one precedence level and associate
left-to-right, so `a || b && c` means `(a || b) && c`; use parentheses when
mixing them.

#### Supported functions

| Category | Functions | Restrictions |
|---|---|---|
| Field access | `exists(.field)`, `del(.field)` | `exists` reads event field paths. `del` supports top-level and nested map/array paths; nested deletion rebuilds the affected container. |
| Scalar conversion | `to_int(v)`, `to_float(v)`, `to_bool(v)`, `to_string(v)` | `to_int`/`to_float` parse strings and numeric values. `to_bool` accepts `true`/`t`/`yes`/`y`, `false`/`f`/`no`/`n` case-insensitively, and integers. Maps and arrays cannot be converted to scalars. |
| Type assertions | `int(v)`, `float(v)`, `bool(v)`, `string(v)` | Return the value only when it already has the requested type; otherwise fail. |
| Container assertions | `object(v)`, `array(v)` | Return a map/array without copying; otherwise fail. |
| Type predicates | `is_null(v)`, `is_string(v)`, `is_integer(v)`, `is_float(v)`, `is_boolean(v)`, `is_object(v)`, `is_array(v)`, `is_nullish(v)`, `is_empty(v)` | Return a boolean type/content test. `is_nullish` follows Vector's null, empty/whitespace string, and `"-"` rules. `is_empty` accepts strings, maps, and arrays. |
| Case conversion | `downcase(v)`, `upcase(v)` | ASCII case conversion; requires a string. |
| String search | `contains(v, s)`, `starts_with(v, s)`, `ends_with(v, s)` | Requires strings. Optional `case_sensitive: false` uses ASCII case folding. |
| String utilities | `strip_whitespace(v)`, `slice(v, start, end)`, `truncate(v, limit, suffix)` | `strip_whitespace` returns a view when possible. `slice` is byte-indexed and currently supports strings only. `truncate` counts UTF-8 code points and may append a suffix. |
| String search/index | `find(v, pattern, from)` | String pattern only; returns a byte offset or `null`. Regex patterns are not implemented. |
| Collection utilities | `length(v)`, `get(v, path)`, `includes(v, item)` | `length` supports strings, maps, and arrays. `get` requires a parsed array of string/integer path segments and returns `null` for a missing path. `includes` supports parsed arrays and compares values with the subset's equality rules. |
| String length | `strlen(v)` | UTF-8 code-point length for strings. |
| Numeric functions | `abs(v)`, `ceil(v, precision)`, `floor(v, precision)`, `round(v, precision)`, `mod(v, modulus)` | Numeric values only. Rounding precision is limited to `[-308, 308]`; `mod` rejects zero and integer overflow. |
| Integer parsing | `parse_int(v, base)` | Parses strings in bases 2–36. Without `base`, supports `0b`, `0o`, `0x`, leading-zero octal, and decimal forms. |
| JSON parsing | `parse_json(v)` | Parses a string into a scalar, map, or array. This subset supports only the `value` argument; Vector's optional `max_depth` and `lossy` parameters are not implemented. |
| Key-value parsing | `parse_key_value(v, key_value_delimiter, field_delimiter, whitespace, accept_standalone_key)` | Logfmt-style parsing. Defaults are `"="`, `" "`, `"lenient"`, and `true`. Values remain strings; duplicate values become arrays; standalone keys become `true`. |
| JSON/object functions | `encode_json(v)`, `merge(to, from, deep)`, `keys(v)`, `values(v)`, `compact(v, ...)`, `flatten(v, ...)` | JSON encoding and collection results are rebuilt in the transform arena. `merge` supports shallow and deep object merging. |
| Array functions | `push(v, item)`, `append(v, items)` | Return rebuilt arrays; input arrays are not modified in place. |
| String functions | `replace(v, pattern, with, count)`, `split(v, pattern, limit)`, `join(v, separator)` | Literal string patterns only; regex patterns are not implemented. `split` and `join` operate on parsed arrays/strings. |
| Regex parsing | `parse_regex(v, pattern, numeric_groups)` | Uses the standard-library regex engine. Named captures are supported through `(?P<name>...)`/`(?<name>...)`; all returned values are strings. |
| Syslog parsing | `parse_syslog(v)` | Supports common RFC 5424 and RFC 3164/HAProxy-shaped messages. Timestamps and process IDs are returned as strings; structured data is returned as nested maps. |

The `!` suffix is accepted for Vector-compatible source syntax, for example
`to_int!(.n)` or `parse_json!(.payload)`. This implementation does not encode
fallibility separately in the compiled function node: `f(v)` and `f!(v)` have
the same runtime behavior here.

#### Runtime and transform restrictions

These are important differences from full Vector VRL:

- **Fallibility:** Vector normally rejects an unhandled fallible expression at
  compile time. `rapid_ingestor` compiles it and reports the runtime error
  instead. In `remap`, `drop_on_error` decides whether the original record is
  dropped or forwarded; `filter`/`route` conditions treat runtime errors as
  non-matches.
- **Error capture:** `.value, err = expression` is supported for remap
  programs. A successful expression assigns `null` to `err`; a failed
  expression assigns the runtime error message as a string and `null` to the
  value. This is intentionally simpler than Vector's structured error value.
- **Record model:** An event has at most 32 top-level fields. Field values can
  be scalar, map, or array, but the event itself remains a flat top-level
  field frame.
- **Path mutation:** Reads support nested maps and numeric array indexes.
  Nested assignments and deletions rebuild the affected MessagePack
  container, so they are not zero-copy operations. Local variables cannot be
  mutated through nested paths.
- **Objects and arrays:** Array/object literals are supported, but newly
  created containers require arena storage. Collection transforms likewise
  rebuild their results.
- **Object merge:** `|` and `|=` are shallow map operations. They do not
  concatenate strings or merge nested maps recursively. For string output use
  assignment and explicit conversion, for example:
  `.message = .name + " " + to_string(.value)`.
- **Memory/lifetime:** Values read from records are views into the input.
  Nested map and array reads walk the encoded MessagePack span without
  materializing the whole container. Values created by conversions, parsing,
  literals, collection functions, and object merges use the transform arena;
  `parse_json` and nested mutations use a JSON decoder while constructing
  their results.
- **Regex/syslog scope:** `parse_regex` compiles a pattern at runtime for
  each call, supports literal string/raw-string patterns rather than a
  separate regex value type, and does not support lookaround or regex-specific
  Vector functions. `parse_syslog` keeps timestamps as strings and does not
  resolve local timezone/year metadata.
- **Option validation:** Built-in `remap`, `sample`, and `throttle` transforms
  reject unknown options rather than silently ignoring them. `remap` does not
  support Vector's `file` or `timezone` options.
- **Sampling/throttling:** `sample` uses a repository-specific key hash, so
  the exact kept key set differs from Vector even when the proportion matches.
  `throttle` is enforced independently on each shard rather than
  process-wide, and `key_field` supports only `{{ field }}` substitution.

#### Vector features not implemented yet

The following are common Vector VRL capabilities that are intentionally
outside this subset. This list is grouped by feature family; the supported
function table above is exhaustive.

| Vector feature family | Examples not supported here |
|---|---|
| Array/object construction and manipulation | `pop`, `range`, `zip`, `set`, `unflatten`, `unique`, `sort`, `map_keys`, `map_values` |
| String manipulation | Formatting helpers, regex-based replace/split/match functions beyond `parse_regex` |
| Parsing and codecs | `parse_grok`, `parse_csv`, `parse_url`, `parse_xml`, `parse_duration`, `parse_size`, `parse_timestamp`, `parse_nginx_log`, `parse_apache_log`, and other parsers not listed above |
| Time and numeric libraries | Timestamp construction/formatting, `now`, date arithmetic, advanced math and statistics functions |
| Encoding, hashing, and cryptography | Base16/base64 codecs, URL codecs, hashes, encryption, compression, and related codec functions |
| Iteration and closures | `for_each`, `map`, `filter`, user-defined functions, closures, unbounded loops, and recursive functions |
| Metadata and error plumbing | `%` metadata paths, `return`, and Vector metadata fields |
| Vector-specific integrations | Enrichment tables, secrets, namespaces, event fan-out from root arrays, and other runtime facilities outside this collector |

Unknown functions and unsupported syntax fail configuration compilation with a
component path and source position. The upstream
[Vector VRL reference](https://vector.dev/docs/reference/vrl/) remains the
reference for semantics and for the list of capabilities that may be added
in future.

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
| `type` | string | `"string"` | `"string"` \| `"int64"` \| `"float64"` \| `"bool"`. A `"float64"` column also accepts integer fields. |
| `encoding` | string | `"json"` | Only applies to `"string"` columns; controls how a non-string field value is coerced to text (`"text"` \| `"json"`). |

On every insert, exactly one value is written per configured column to keep
row alignment: a missing field or a type mismatch writes that type's zero
value (empty string / `0` / `false`). Extra record fields not present in the
schema are ignored. Use a [`remap`](#remap) transform to convert a field to
the column's type first, for example `.duration_ms = to_int!(.duration_ms)`.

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
- Transform conditions and `remap` programs that do not compile, and
  unknown or unsupported `remap`, `sample`, and `throttle` options.
- Named component errors include their component path, for example
  `sources.otlp_in: ...`, `transforms.errors: ...`, or
  `sinks.traces: ...`.

## More examples

See [examples/](examples) for complete, runnable configuration files
covering each feature above, and
[/home/vsuraev/rapid_ingestor/benchmarking](/home/vsuraev/rapid_ingestor/benchmarking)
for the configs used by the throughput benchmarking scripts.
