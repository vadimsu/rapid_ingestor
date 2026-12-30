# Configuration examples

Self-contained configuration files demonstrating one feature area each. See
the [full configuration guide](../README.md) for field-by-field reference.

| File | Demonstrates |
|---|---|
| [01-minimal-forward.json](01-minimal-forward.json) | Smallest possible pipeline: one Forward source, one ClickHouse sink. |
| [02-opentelemetry.json](02-opentelemetry.json) | OTLP/gRPC source with its `traces`/`metrics`/`logs` ports routed to separate tables. |
| [03-tls-mutual-tls.json](03-tls-mutual-tls.json) | Plaintext and mutual-TLS Forward/OTLP sources, and native-protocol TLS to ClickHouse. |
| [04-routing-and-filtering.json](04-routing-and-filtering.json) | `filter` and `route` transforms. |
| [05-multi-column-clickhouse.json](05-multi-column-clickhouse.json) | Multi-column/superset-schema sink mode with an explicit `columns` schema. |
| [06-single-column-modes.json](06-single-column-modes.json) | All four single-column serialization modes (`raw_text`, `tag_map`, `dynamic`, `json`) side by side. |
| [07-credentials-and-spill.json](07-credentials-and-spill.json) | Environment-variable credential injection and the persistent on-disk spill queue. |
| [08-internal-metrics-prometheus.json](08-internal-metrics-prometheus.json) | `internal_metrics` source paired with a `prometheus_exporter` sink. |
| [09-legacy-array-format.json](09-legacy-array-format.json) | The legacy flat-array format, including a Unix-domain-socket source. |
| [10-otlp-extracted-fields.json](10-otlp-extracted-fields.json) | OTLP item extraction, routing by `service.name`/`status`, and ClickHouse columns for selected fields. |
| [11-transforms.json](11-transforms.json) | VRL conditions, `remap` (rename, add, remove fields), a `route` with the default `_unmatched` output, `throttle` per service, and trace-coherent `sample`. |
| [11-transforms-test.json](11-transforms-test.json) | Finite transform-test fixture with a deterministic throttle/sample setup for `tests/transforms_system_test.py`. |

None of these point at a specific benchmarking topology; see
[/home/vsuraev/rapid_ingestor/benchmarking](/home/vsuraev/rapid_ingestor/benchmarking)
for the configs actually used by the throughput comparison scripts.
