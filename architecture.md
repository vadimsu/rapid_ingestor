Goals:
- highest possible efficiency in terms of CPU consumption for a given data rate
- highest possible efficiency in memory consumption
- highest possible throughput (theoretical limit equals theoretical limit of the underlying hardware)
- high reliability

Principles:

To reach the goals listed above, the following principles need to be followed:
- Minimize context switches
- Minimize memory copying
- Maximize cache efficiency
- Maximize algorithmic efficiency (incl using proper data structures)
- Total unblocking (no wait states)

Framework and language choice:
Seastar is chosen to serve as a framework as it naturally follows the principles listed above:
- integrates most advanced technologies for kernel bypass (io_uring, DPDK) (context switching optimization, zero-copying)
- provides an infrastructure for buffer manipulation from the point it (or fragment(s) of it) is submitted to a fill ring to the point it (or fragment(s) of it) is submitted to a transmit ring (addresses memory copying minimization)
- provides its own, more efficient implementation of future-continuation, smart pointers and coroutines mechanisms (addresses memory & cache efficiency)
- follows and encourages to follow share-nothing approach (addresses context switching minimization, memory copying minimization, cache efficiency maximization)
- fully unblocked by design

Data Input (plugins):

- Forward protocol

Data manipulation (plugins):

- Currently none

Data output (plugins):

- Clickhouse via Native protocol

Data flow:

- listener sockets are open on each shard (Seastar's terminology)
- Connections are accepted
- Data is received and stored (an array of fragments)
- Brief parsing is done to determine whether enough data is received for a record
	- If enough data - full parsing is performed. An array of views is created to point to each record/field rather than copying them
	- If not enough data - parsing stops until more data arrives; already-consumed fragments are compacted away so the buffer does not grow unbounded while waiting
- Once a record is fully parsed, it is handed to a per-shard sink callback (`ProtocolEngine::RecordSink`) set on the connection's `Protocol`; with no sink configured, records are only counted

Sharding model:

- One listener is sharded across all cores (`seastar::sharded<Listener>`), each shard independently accepting connections on the same listening address (SO_REUSEPORT-style fan-out)
- Each accepted connection is pinned to the shard that accepted it for its whole lifetime - no cross-shard hand-off, no shared state, no locking (share-nothing)
- Per-connection state (socket, receive buffer chain, parser cursor) lives entirely on its owning shard
- Aggregate stats (messages parsed, bytes processed) are collected on demand via `map_reduce` across shards; a 1s timer on the main shard polls and prints the total

Forward protocol support:

- Implements the Fluent Forward protocol (msgpack-encoded) in all three wire formats: Message mode (`[tag, time, record, options?]`), Forward mode (`[tag, entries[], options?]`) and PackedForward mode (`[tag, binary-or-string blob, options?]`)
- PackedForward blobs may be gzip-compressed (`options.compressed == "gzip"`); decompression is handled with zlib, bounded by a max decompressed size to guard against zip bombs
- Record fields are walked directly over the msgpack bytes in place (`parse_msgpack_map_zero_copy`) - keys/values are `std::string_view`s into the original network buffer, not copies

Memory management:

- Incoming bytes are appended to a `seastar::net::packet` chain as they arrive, reusing Seastar's zero-copy buffer model (no copy from the receive buffer into a separate parse buffer)
- Completeness of the next message is probed non-destructively (cursor snapshot/restore) before committing to parse it, so a partial message never corrupts parser state
- `seastar::net::packet`'s fragment deleters are chained for the lifetime of the whole packet, so trimming/consuming fragments alone does not free memory - the engine periodically compacts the unconsumed tail into a fresh packet to actually reclaim memory from already-parsed data
- Hard caps on tag length, entry counts, blob size, decompressed size and total unparsed backlog bound memory use regardless of what a (possibly adversarial) client declares; violations are treated as fatal and the connection is closed
- Record ownership has three explicit modes:
	- borrowed `InternalRecordView` values are zero-copy and valid only during the parser callback
	- retained `OwnedRecord` values share an immutable backing owner and report the full retained byte count
	- materialized `OwnedRecord` values copy field data into record-owned strings and do not retain parser buffers
  Retention falls back to materialization when no backing owner is available. The backing owner is intentionally not exposed as a Seastar or MsgPack type; future protocol adapters can attach packet or decompression storage without changing the record contract. Retained bytes must be included in backpressure accounting because one record may keep unrelated records in the same input buffer alive.

Configuration:

- See [config/README.md](config/README.md) for the full, field-by-field
  configuration guide (sources, transforms, sinks, TLS, credential
  injection, backpressure/batching, the persistent spill queue, and internal
  metrics) and [config/examples/](config/examples) for runnable example
  files; see [METRICS.md](METRICS.md) for the list of metrics that enables;
  the summary below is internals-focused.
- JSON config file (see benchmarking/config.json) supports both the legacy
  arrays and a named Vector-style DAG. Named `sources`, `transforms`, and
  sinks use `inputs` references; source ports are resolved by the registered
  source component type. Named sources may declare additional mappings with a
  `ports` object whose values are runtime tags. The compiler validates
  references, duplicate IDs, cycles, and computes a deterministic topological
  order. Unknown or conflicting ports fail during runtime-plan compilation.
  Synchronous `filter`, `route`, `remap`, `sample`, and `throttle` transforms
  execute through the compiled runtime plan. Conditions and `remap` programs
  are a subset of VRL, compiled once per shard into a flat node array
  (`src/rapid_ingestor_vrl.cc`) and evaluated against the record's field
  index without copying field values; `src/rapid_ingestor_transforms.cc`
  holds the per-shard transform state.
- Example sink configs under `benchmarking/`, one per mode:
	- `config.json` / `config_vm_loopback.json` / `config_unixdomain.json` - default single-column `raw_text` mode (unchanged `payload` column)
	- `config_single_column_text.json` - single-column mode with a renamed `target_column` and explicit flat-text `encoding`
	- `config_single_column_json.json` - single-column mode with a renamed `target_column`, `tag_map`'s `Map(String, String)` projection, and explicit JSON `encoding`
	- `config_multi_column.json` - multi-column/superset-schema mode mixing string/int64/bool columns, one aliased column, and JSON coercion of a nested-map field
	- `config_multi_column_aliasing.json` - multi-column mode focused purely on explicit aliasing (every `source` field renamed to a differently-named `target_column`)
- The current runtime adapter still starts the first usable source and first
  sink. Runtime routing now follows the compiled graph and supports sink
  fan-out. Transform types without a registered factory are rejected when
  the runtime plan is compiled.

- Runtime components use a dynamically constructed compiled execution plan.
  Each node stores a process function, component state, and prebuilt numeric
  edges. Source output-port checks are resolved during plan construction
  without virtual calls, futures, or per-record component allocation.
  ClickHouse nodes invoke the existing per-shard sink directly.
- Process functions and named ports are registered by component type/name
  during startup. A port registration maps a source type and configured port
  name to its runtime tag. Tagged edges are indexed by their runtime tag, so
  dispatch visits only the matching edge bucket plus untagged edges instead of
  scanning every outgoing edge. The base execution plan is independent of
  concrete sink and source types.
- Factories return opaque runtime instances containing the process callback,
  state ownership, lifecycle, backpressure, and statistics callbacks. The
  router therefore does not construct concrete sink objects directly.
- The internal plugin registration seam extends the component registry with
  capability negotiation (`PluginInfo`), plugin initialization, and factories
  that receive only the component's JSON configuration subtree. Plugin names
  are the same strings used by configuration `type` fields. Legacy built-in
  factories remain supported while plugin factories are introduced.
- Plugin configuration is validated for registration and capability metadata
  before a per-component factory is invoked. A borrowed record view remains
  shard-local and callback-scoped; cross-core or asynchronous plugins must
  first create an owned record and transfer that ownership explicitly.
- Plugin factories may return an `onData` callback and an optional bind
  callback. After graph edges are compiled, the core gives the bind callback
  prebound default and named output handles. Plugins should retain those
  handles during binding and emit records through them; output names are not
  resolved on the per-record path. Missing named ports fail during binding,
  while the default output represents the component's untagged downstream
  edges.

Output: ClickHouse sink (native TCP protocol):

- `native_protocol.hh` is a minimal, reusable ClickHouse native-TCP-protocol client (handshake, `executeQuery` for DDL, a Block decoder, and `insertRows()` for an arbitrary ordered set of String/Int64/UInt8-typed columns)
- One `ClickHouseSink` instance is created and connected per shard (its own `ClickHouseNativeConnection`, its own pending batch) - never shared across shards, consistent with the share-nothing model
- Two insertion modes, selected by whether `Sink::columns` is configured:
	- **Single-column mode** (default, `Sink::columns` empty): rather than hand-rolling native-wire encoders for ClickHouse's `Map`/`Variant`/`Dynamic`/`JSON` column types (high-risk, version-sensitive), every mode inserts the whole record into one plain `String` column - `Sink::target_column` (defaults to `payload`) - and lets ClickHouse DDL (a `MATERIALIZED` column) project it into the fancier type server-side. Four serialization modes (`Sink::mode`) control what the target column holds and what projection is added in `ClickHouseSink::start()`:
		1. `raw_text` - simple flat `key=value,key2=value2` text, nested maps as `{k=v;k2=v2}`; no materialized column
		2. `tag_map` - JSON object text; adds `fields Map(String, String) MATERIALIZED JSONExtract(<target_column>, 'Map(String, String)')`
		3. `dynamic` - JSON object text; adds `fields Map(String, Variant(String, Int64, Float64, UInt8)) MATERIALIZED JSONExtract(...)` (targets ClickHouse 24.8+, needs `allow_experimental_variant_type`)
		4. `json` - JSON object text; adds `doc JSON MATERIALIZED <target_column>` (targets ClickHouse 24.8+, needs `allow_experimental_json_type`)
	  `Sink::encoding` (`text` | `json`) overrides the text format independently of `mode` (default: `text` for `raw_text`, `json` otherwise).
	- **Multi-column / superset-schema mode** (`Sink::columns` non-empty): the incoming record is treated as a superset of an explicit column schema. Each `Sink::columns` entry maps one record field (`source`) onto one ClickHouse column (`target_column`, defaults to `source` - i.e. explicit aliasing when they differ) of a configured `type` (`string` | `int64` | `bool`). `ClickHouseSink::start()` creates the landing table directly from this schema (`CREATE TABLE ... ORDER BY tuple()`) instead of a single payload column. On every `add()`, exactly one value is written per configured column to keep row alignment: a missing field or a type mismatch writes that type's zero value (empty string / 0 / false); a present String-column field that isn't itself a msgpack string is coerced to text via `encoding` (`text` | `json`, default `json`). Extra fields in the record that aren't in the schema are simply ignored.
- Records batch in memory per shard (row count / byte size thresholds, or a 1s timer) before a single `insertRows()` Block-encodes and sends them; a failed insert is logged and the batch is dropped (no retry/durability yet)
- Known limitations: single global sink/mode (no per-tag routing to different tables/modes yet), no reconnect-on-drop, no backpressure between the sink falling behind and the receive path


Current status / not yet implemented:

- ClickHouse sink: implemented for all 4 single-column modes plus the multi-column/superset-schema mode, but no retry/reconnect on connection loss or insert failure, no per-tag routing to multiple tables/modes, no backpressure into the receive path
- TLS listener support: enabled for TCP sources when `certificate` and `key`
  are configured. PEM credentials are loaded before accepting connections;
  `trusted` optionally enables mutual TLS and requires a client certificate
  signed by that trust store. Unix-domain sources remain unencrypted.
- The Forward and OTLP traffic generators support `--tls-ca` for server
  verification and optional `--tls-cert`/`--tls-key` client credentials for
  mutual TLS. Plaintext remains the default.
- ClickHouse native TLS is enabled per sink with `tls: true`; use the secure
  native port (normally `9440`). `tls_ca` configures the trusted CA, while
  `tls_cert` and `tls_key` optionally provide client credentials for mutual
  TLS and must be supplied together. `tls_server_name` controls hostname
  verification and defaults to the configured ClickHouse host.
- ClickHouse credentials may be injected without putting secret values in the
  configuration file:
  - `username_env` / `password_env` read the named process environment variables.
  - `username_file` / `password_file` read a mounted secret file and remove
    trailing newline characters.
  - Environment and file sources are mutually exclusive for each credential;
    missing variables and unreadable files fail configuration startup.
- Credential-injection examples are provided in
  `benchmarking/config_credentials_env.json` and
  `benchmarking/config_credentials_file.json`. The generic launchers
  `benchmarking/run_vm.sh` and `benchmarking/run_bare_metal.sh` accept the
  configuration file as their first argument, followed by additional Seastar
  options. `CPUS` can override their default CPU range.
- Source admission controls are configurable per source:
  - `max_input_bytes` caps total bytes accepted on one connection (`0` disables
    the cap; default `0`). Long-lived streams should normally leave this
    lifetime quota disabled and rely on the protocol-specific parser limits.
  - `max_connections` caps active connections on each shard (`0` disables the
    cap; default `1024`); excess connections are closed immediately.
  - `rate_limit_bytes_per_second` enables a per-shard token-bucket input limit;
    `rate_limit_burst_bytes` optionally sets its burst size. Both rate fields
    default to `0` (unlimited).
- Data manipulation plugins: none yet

Testing and benchmarking:

- tests/message_parser_regression_test.cc exercises the Forward-protocol parser directly
- forward_traffic_gen/ is a standalone load generator used to drive sustained high-throughput benchmarks against the listener
- otel_traffic_gen/ is a Seastar/nghttp2 load generator for OTLP/gRPC traces, metrics, and logs
- benchmarking/ holds comparison configs/scripts against Fluent Bit and Vector over both TCP and Unix domain sockets
