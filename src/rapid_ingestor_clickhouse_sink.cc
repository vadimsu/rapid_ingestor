
#include "rapid_ingestor_clickhouse_sink.hh"
#include <span>
#include <charconv>
#include <cmath>
#include <cstring>
#include "rapid_ingestor_pipeline.hh"
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/util/defer.hh>
#include "nlohmann/json.hpp"

namespace RapidIngestor {

void ClickHouseSink::setMetrics(ComponentMetricsHandle* metrics) {
	_metrics = metrics;
}

namespace {

uint64_t spillIdentity(const Sink& config) {
	uint64_t hash = 1469598103934665603ull;
	auto add = [&hash](std::string_view value) {
		for (unsigned char c : value) {
			hash ^= c;
			hash *= 1099511628211ull;
		}
	};
	add(config.id);
	add(config.database_table);
	add(config.mode);
	add(config.host);
	add(std::to_string(config.port));
	return hash;
}

std::filesystem::path shardSpillPath(const Sink& config) {
	if (config.spill_path.empty()) {
		return {};
	}
	return std::filesystem::path(fmt::format(
		"{}.shard{}.sink{:016x}", config.spill_path,
		seastar::this_shard_id(), spillIdentity(config)));
}

}

inline SinkMode parseSinkMode(const seastar::sstring& mode) {
	if (mode == "tag_map") return SinkMode::TagMap;
	if (mode == "dynamic") return SinkMode::DynamicType;
	if (mode == "json") return SinkMode::NativeJson;
	if (!mode.empty() && mode != "raw_text") {
		fmt::print("Unknown ClickHouse sink mode '{}', defaulting to raw_text\n", mode);
	}
	return SinkMode::RawText;
}

// Controls how a record (single-column mode) or a field value coerced into a
// String column (multi-column mode, see CHColumnType below) is rendered:
// "text" is the flat "k=v;k2=v2" shape from encodeRecordFlatText()/
// encodeValueAsFlatText(), "json" is a JSON value from encodeRecordJson()/
// encodeValueAsJson().
//enum class FieldEncoding { Text, Json };

inline FieldEncoding parseFieldEncoding(const seastar::sstring& encoding, FieldEncoding fallback) {
	if (encoding == "json") return FieldEncoding::Json;
	if (encoding == "text") return FieldEncoding::Text;
	if (!encoding.empty()) {
		fmt::print("Unknown ClickHouse encoding '{}', defaulting to {}\n",
			encoding, fallback == FieldEncoding::Json ? "json" : "text");
	}
	return fallback;
}

inline CHColumnType parseCHColumnType(const seastar::sstring& type) {
	if (type == "int64" || type == "Int64") return CHColumnType::Int64;
	if (type == "bool" || type == "Bool") return CHColumnType::Bool;
	if (type == "float64" || type == "Float64") return CHColumnType::Float64;
	if (!type.empty() && type != "string" && type != "String") {
		fmt::print("Unknown ClickHouse column type '{}', defaulting to String\n", type);
	}
	return CHColumnType::String;
}

inline seastar::sstring chWireTypeName(CHColumnType type) {
	switch (type) {
		case CHColumnType::Int64: return seastar::sstring("Int64");
		case CHColumnType::Bool: return seastar::sstring("UInt8");
		case CHColumnType::Float64: return seastar::sstring("Float64");
		default: return seastar::sstring("String");
	}
}

namespace detail {

inline void putU64(seastar::sstring& out, uint64_t value) {
	for (unsigned i = 0; i != 8; ++i) {
		auto byte = static_cast<char>(value);
		out.append(&byte, 1);
		value >>= 8;
	}
}
inline uint64_t getU64(std::string_view in, size_t& pos) {
	if (pos + 8 > in.size()) throw std::runtime_error("invalid spilled ClickHouse batch");
	uint64_t value = 0;
	for (unsigned i = 0; i != 8; ++i) value |= uint64_t(uint8_t(in[pos++])) << (8 * i);
	return value;
}
inline void putBytes(seastar::sstring& out, std::string_view value) {
	auto length = value.size();
	while (length >= 0x80) {
		auto byte = static_cast<char>((length & 0x7f) | 0x80);
		out.append(&byte, 1);
		length >>= 7;
	}
	auto byte = static_cast<char>(length);
	out.append(&byte, 1);
	out.append(value.data(), value.size());
}
inline std::string_view getBytes(std::string_view in, size_t& pos) {
	uint64_t length = 0;
	unsigned shift = 0;
	for (;;) {
		if (pos == in.size() || shift > 63) throw std::runtime_error("invalid spilled ClickHouse batch");
		auto c = uint8_t(in[pos++]);
		length |= uint64_t(c & 0x7f) << shift;
		if (!(c & 0x80)) break;
		shift += 7;
	}
	if (length > in.size() - pos) throw std::runtime_error("invalid spilled ClickHouse batch");
	auto result = in.substr(pos, length);
	pos += length;
	return result;
}

inline void jsonEscapeInto(std::string& out, std::string_view s) {
	ClickHouseNative::appendJsonEscapedString(out, seastar::sstring(s.data(), s.size()));
}

inline void appendChar(std::string& out, char value) {
	out.push_back(value);
}

inline void encodeOpaqueAsJson(std::string& out, std::string_view raw) {
	const auto* begin = reinterpret_cast<const uint8_t*>(raw.data());
	const auto* end = begin + raw.size();
	const auto value = nlohmann::json::from_msgpack(begin, end, true, false);
	if (value.is_discarded()) {
		out += "null";
	} else {
		out += value.dump();
	}
}

// Renders one field's value as JSON, recursing into nested maps (captured by
// parse_msgpack_map_zero_copy() as a raw, not-yet-decoded msgpack span).
inline void encodeValueAsJson(std::string& out, const MsgPackElement& elem) {
	switch (elem.type) {
		case MsgPackType::String:
			appendChar(out, '"');
			jsonEscapeInto(out, elem.val);
			appendChar(out, '"');
			break;
		case MsgPackType::Integer:{
			char buf[24];
            auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), elem.as_int());
            out.append(buf, ptr - buf);
			break;
		}
		case MsgPackType::Map: {
			detail::appendChar(out, '{');
			StackLogFrame nested = parse_msgpack_map_zero_copy(elem.val);
			for (size_t i = 0; i < nested.count; ++i) {
				if (i) detail::appendChar(out, ',');
				detail::appendChar(out, '"');
				jsonEscapeInto(out, nested.elements[i].key);
				out += "\":";
				encodeValueAsJson(out, nested.elements[i]);
			}
			detail::appendChar(out, '}');
			break;
		}
		case MsgPackType::Array:
			encodeOpaqueAsJson(out, elem.val);
			break;
		case MsgPackType::Boolean:
			out += (!elem.val.empty() && elem.val[0] != 0) ? "true" : "false";
			break;
		case MsgPackType::Float: {
			const double value = elem.as_float();
			if (!std::isfinite(value)) {
				out += "null";
				break;
			}
			char buf[32];
			auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), value);
			out.append(buf, ptr - buf);
			break;
		}
		default:
			out += "null";
	}
}

// Renders one field's value as the "flat text" format used by RawText mode:
// same shape, just without JSON quoting/escaping - nested maps become
// "{k=v;k2=v2}". Deliberately minimal, matching the "simple string
// serialization" the mode is meant to provide.
inline void encodeValueAsFlatText(std::string& out, const MsgPackElement& elem) {
	switch (elem.type) {
		case MsgPackType::Integer:{
			char buf[24];
			auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), elem.as_int());
			out.append(buf, ptr - buf);
			break;
		}
		case MsgPackType::Map: {
			detail::appendChar(out, '{');
			StackLogFrame nested = parse_msgpack_map_zero_copy(elem.val);
			for (size_t i = 0; i < nested.count; ++i) {
				if (i) appendChar(out, ';');
				out.append(nested.elements[i].key.data(), nested.elements[i].key.size());
				appendChar(out, '=');
				encodeValueAsFlatText(out, nested.elements[i]);
			}
			appendChar(out, '}');
			break;
		}
		case MsgPackType::Array:
			encodeOpaqueAsJson(out, elem.val);
			break;
		case MsgPackType::Boolean:
			out += (!elem.val.empty() && elem.val[0] != 0) ? "true" : "false";
			break;
		case MsgPackType::Float:
			out += Vrl::formatFloat(elem.as_float());
			break;
		default:
			out.append(elem.val.data(), elem.val.size());
	}
}

} // namespace detail

static seastar::sstring serializeBatch(const ClickHouseNative::ColumnBatch& batch) {
	seastar::sstring out;
	detail::putU64(out, batch.rows);
	detail::putU64(out, batch.columns.size());
	for (const auto& column : batch.columns) {
		detail::putBytes(out, std::string_view(column.name.data(), column.name.size()));
		detail::putBytes(out, std::string_view(column.type.data(), column.type.size()));
		ClickHouseNative::putVarUInt(out, column.encoded_size);
		column.encode(out);
	}
	return out;
}

static ClickHouseNative::ColumnBatch deserializeBatch(
	seastar::lw_shared_ptr<const seastar::sstring> storage) {
	std::string_view input(storage->data(), storage->size());
	size_t pos = 0;
	auto rows = detail::getU64(input, pos);
	auto count = detail::getU64(input, pos);
	if (count > 100000) throw std::runtime_error("invalid spilled ClickHouse batch column count");
	ClickHouseNative::ColumnBatch batch;
	batch.rows = rows;
	batch.columns.reserve(count);
	for (uint64_t i = 0; i < count; ++i) {
		auto name = detail::getBytes(input, pos);
		auto type = detail::getBytes(input, pos);
		auto data = detail::getBytes(input, pos);
		auto data_offset = static_cast<size_t>(data.data() - input.data());
		batch.columns.push_back(ClickHouseNative::makePrebakedRawColumnShared(
			seastar::sstring(name.data(), name.size()),
			seastar::sstring(type.data(), type.size()),
			storage, data_offset, data.size()));
	}
	if (pos != input.size()) throw std::runtime_error("trailing bytes in spilled ClickHouse batch");
	return batch;
}

static uint64_t serializedBatchRows(std::string_view input) {
	size_t pos = 0;
	return detail::getU64(input, pos);
}

// Encodes a full record as a JSON object, e.g. {"k1":"v1","k2":42}, appending
// to an existing buffer (reused across calls to avoid per-record allocation).
// Used by tag_map/dynamic/json modes - they all insert the same JSON text,
// the DDL added in ClickHouseSink::start() is what actually projects it into
// Map/Variant/JSON columns server-side.
inline void encodeRecordJsonInto(std::string& out, const StackLogFrame& frame) {
	detail::appendChar(out, '{');
	for (size_t i = 0; i < frame.count; ++i) {
		if (i) detail::appendChar(out, ',');
		detail::appendChar(out, '"');
		detail::jsonEscapeInto(out, frame.elements[i].key);
		out += "\":";
		detail::encodeValueAsJson(out, frame.elements[i]);
	}
	detail::appendChar(out, '}');
}

inline std::string encodeRecordJson(const StackLogFrame& frame) {
	std::string out;
	encodeRecordJsonInto(out, frame);
	return out;
}

// Encodes a full record as flat "key=value,key2=value2" text. Used by
// raw_text mode.
inline void encodeRecordFlatText(std::string& out, const StackLogFrame& frame) {
	for (size_t i = 0; i < frame.count; ++i) {
		if (i) detail::appendChar(out, ',');
		out.append(frame.elements[i].key.data(), frame.elements[i].key.size());
		detail::appendChar(out, '=');
		detail::encodeValueAsFlatText(out, frame.elements[i]);
	}
}

// Bulk-inserts parsed Forward-protocol records into ClickHouse over the
// native TCP protocol. One instance per shard (own connection, own pending
// batch) - never shared across shards, matching Seastar's share-nothing model.
ClickHouseSink::ClickHouseSink(const Sink& config)
		: _table(config.database_table)
		, _mode(parseSinkMode(config.mode))
		, _targetColumn(config.target_column)
		, _encoding(parseFieldEncoding(config.encoding,
			_mode == SinkMode::RawText ? FieldEncoding::Text : FieldEncoding::Json))
		, _host(config.host)
		, _port(seastar::to_sstring(config.port))
		, _dbname(config.dbname)
		, _username(config.username)
		, _password(config.password)
		, _tls(config.tls)
		, _tlsCa(config.tls_ca)
		, _tlsCert(config.tls_cert)
		, _tlsKey(config.tls_key)
		, _tlsServerName(config.tls_server_name)
		, _maxBatchBytes(config.max_batch_bytes)
		, _backpressurePauseBytes(config.backpressure_pause_bytes)
		, _backpressureResumeBytes(config.backpressure_resume_bytes)
		, _insertTimeout(config.insert_timeout_seconds)
		, _pendingRows(0)
		, _pendingBytes(0)
		, _bufferedBatches(shardSpillPath(config),
			config.spill_max_bytes ? config.spill_max_bytes : config.max_batch_bytes * 16) {
	_payloadColumnDataIdx = 0;
	_payloadColumnData[0] = {};
	_payloadColumnData[0].reserve(_maxBatchBytes + 65536);
	_payloadColumnData[1] = {};
	_payloadColumnData[1].reserve(_maxBatchBytes + 65536);
	_scratchBuffer.reserve(65536);
	if (!config.columns.empty()) {
		// Multi-column superset schema: config.columns is a subset of
		// the input record's fields, each mapped onto its own
		// ClickHouse column (with optional aliasing/type coercion).
		size_t reserve_bytes = (_maxBatchBytes / config.columns.size()) + 65536;
		_columns.reserve(config.columns.size());
		for (auto& c : config.columns) {
			_columns.emplace_back();
			ColumnState& cs = _columns.back();
			cs.source = c.source;
			cs.target = c.target_column.empty() ? c.source : c.target_column;
			cs.type = parseCHColumnType(c.type);
			cs.encoding = parseFieldEncoding(c.encoding, FieldEncoding::Json);
			cs.buffers[0].reserve(reserve_bytes);
			cs.buffers[1].reserve(reserve_bytes);
		}
	}
}

// Connects, creates the landing table if needed, and adds the per-mode
// materialized projection. If ClickHouse is temporarily unavailable, start
// still arms the reconnect timer so add() can durably spill pending batches.
seastar::future<> ClickHouseSink::start() {
	co_await _bufferedBatches.recover();
	_bufferedBatchRows = 0;
	_bufferedBatches.forEach([this](const seastar::sstring& record) {
		try {
			_bufferedBatchRows += serializedBatchRows(record);
		} catch (...) {
			fmt::print(stderr, "ClickHouse sink: ignoring invalid spilled batch during recovery\n");
		}
	});
	try {
		_conn = co_await seastar::with_timeout(
			std::chrono::steady_clock::now() + std::chrono::seconds(30),
			ClickHouseNative::ClickHouseNativeConnection::connect(
				_host, _port, _dbname, _username, _password, _tls, _tlsCa, _tlsCert,
				_tlsKey, _tlsServerName));
		if (_metrics) _metrics->connection_state = 1;
	} catch (const std::exception& e) {
		if (_metrics) _metrics->connection_state = 0;
		fmt::print(stderr, "ClickHouse sink: initial connection failed: {}; "
			"buffering until reconnect\n", e.what());
		scheduleReconnect();
	} catch (...) {
		fmt::print(stderr, "ClickHouse sink: initial connection failed; "
			"buffering until reconnect\n");
		scheduleReconnect();
	}
	std::exception_ptr startup_error;
	try {
	if (_conn) {
	fmt::print("Clickhouse connection established\n");

	if (!_columns.empty()) {
		// Multi-column mode: the table's schema is the explicit `columns`
		// list - the input record is expected to be a superset of it, not
		// the other way round, so there's no per-mode JSON/Map projection
		// here (unlike single-column mode below).
		std::string columnDefs;
		for (size_t i = 0; i < _columns.size(); ++i) {
			if (i) columnDefs += ", ";
			columnDefs.append(_columns[i].target.data(), _columns[i].target.size());
			columnDefs += ' ';
			auto wireType = chWireTypeName(_columns[i].type);
			columnDefs.append(wireType.data(), wireType.size());
		}
		co_await _conn->executeQuery(fmt::format(
			"CREATE TABLE IF NOT EXISTS {} ({}) ENGINE = MergeTree() ORDER BY tuple()",
			_table, columnDefs));
		fmt::print("clickhouse table created ({} columns)\n", _columns.size());
	} else {
		co_await _conn->executeQuery(fmt::format(
			"CREATE TABLE IF NOT EXISTS {} ({} String) ENGINE = MergeTree() ORDER BY ({})",
			_table, _targetColumn, _targetColumn));
		fmt::print("clickhouse table created\n");
		switch (_mode) {
			case SinkMode::RawText:
				fmt::print("raw text\n");
				break;
			case SinkMode::TagMap:
				co_await _conn->executeQuery(fmt::format(
					"ALTER TABLE {} ADD COLUMN IF NOT EXISTS fields Map(String, String) "
					"MATERIALIZED JSONExtract({}, 'Map(String, String)')",
					_table, _targetColumn));
				break;
			case SinkMode::DynamicType:
				// Session-scoped setting: stays enabled on `_conn` for every later
				// query (including the inserts below), since it's the same connection.
				co_await _conn->executeQuery("SET allow_experimental_variant_type = 1, allow_suspicious_variant_types = 1");
				co_await _conn->executeQuery(fmt::format(
					"ALTER TABLE {} ADD COLUMN IF NOT EXISTS fields Map(String, Variant(String, Int64, Float64, UInt8)) "
					"MATERIALIZED JSONExtract({}, 'Map(String, Variant(String, Int64, Float64, UInt8))')",
					_table, _targetColumn));
				break;
			case SinkMode::NativeJson:
				co_await _conn->executeQuery("SET allow_experimental_json_type = 1");
				co_await _conn->executeQuery(fmt::format(
					"ALTER TABLE {} ADD COLUMN IF NOT EXISTS doc JSON MATERIALIZED {}",
					_table, _targetColumn));
				break;
		}
	}
	}
	fmt::print("starting timer to flush\n");
	_flushTimer.set_callback([this] {
		(void)onFlushTimer().handle_exception([] (std::exception_ptr error) {
			try {
				std::rethrow_exception(error);
			} catch (const std::exception& e) {
				fmt::print(stderr, "ClickHouse sink timer failed: {}\n", e.what());
			} catch (...) {
				fmt::print(stderr, "ClickHouse sink timer failed\n");
			}
		});
	});
	_flushTimer.arm_periodic(kFlushInterval);
	fmt::print("timer to flush started\n");
	} catch (...) {
		startup_error = std::current_exception();
	}
	if (startup_error) {
		auto connection = std::move(_conn);
		if (connection) {
			try {
				co_await connection->close();
			} catch (...) {
			}
		}
		std::rethrow_exception(startup_error);
	}
}

seastar::future<> ClickHouseSink::onFlushTimer() {
	if (_flushInProgress) {
		co_return;
	}
	if (!_conn) {
		co_await reconnect();
	}
	for (unsigned batch = 0; batch != 64 && _conn; ++batch) {
		if (_pendingRows == 0 && _bufferedBatches.empty()) {
			break;
		}
		co_await flush();
	}
}

void ClickHouseSink::triggerFlush() {
	(void)flush().handle_exception([] (std::exception_ptr error) {
		try {
			std::rethrow_exception(error);
		} catch (const std::exception& e) {
			fmt::print(stderr, "ClickHouse sink: size-triggered flush failed: {}\n", e.what());
		} catch (...) {
			fmt::print(stderr, "ClickHouse sink: size-triggered flush failed\n");
		}
	});
}

seastar::future<> ClickHouseSink::reconnect() {
	auto now = std::chrono::steady_clock::now();
	if (_conn || _reconnectInProgress || now < _nextReconnectAttempt) {
		co_return;
	}
	_reconnectInProgress = true;
//	fmt::print("ClickHouse sink: reconnect attempt {} {} {} {} {} {} {} {} {} {}\n",_host,_port,_dbname,_username,_password,_tls,_tlsCa,_tlsCert,_tlsKey,_tlsServerName);
	std::exception_ptr connection_error;
	try {
		_conn = co_await seastar::with_timeout(
			std::chrono::steady_clock::now() + std::chrono::seconds(30),
			ClickHouseNative::ClickHouseNativeConnection::connect(
				_host, _port, _dbname, _username, _password, _tls, _tlsCa, _tlsCert,
				_tlsKey, _tlsServerName));
		if (_metrics) _metrics->connection_state = 1;
		if (_mode == SinkMode::DynamicType) {
			co_await _conn->executeQuery(
				"SET allow_experimental_variant_type = 1, "
				"allow_suspicious_variant_types = 1");
		} else if (_mode == SinkMode::NativeJson) {
			co_await _conn->executeQuery(
				"SET allow_experimental_json_type = 1");
		}
		_reconnectBackoff = std::chrono::milliseconds(1000);
		_nextReconnectAttempt = {};
		fmt::print("ClickHouse sink: connection established\n");
	} catch (...) {
		connection_error = std::current_exception();
	}
	if (connection_error) {
		if (_metrics) {
			_metrics->connection_state = 0;
			++_metrics->retries;
		}
		try {
			std::rethrow_exception(connection_error);
		} catch (const std::exception& e) {
			fmt::print(stderr, "ClickHouse sink: connection attempt failed: {}; "
				"retrying in {} ms\n", e.what(), _reconnectBackoff.count());
		} catch (...) {
			fmt::print(stderr, "ClickHouse sink: connection attempt failed; "
				"retrying in {} ms\n", _reconnectBackoff.count());
		}
		auto connection = std::move(_conn);
		if (connection) {
			try {
				co_await connection->close();
			} catch (...) {
			}
		}
		scheduleReconnect();
	}
	_reconnectInProgress = false;
}

void ClickHouseSink::scheduleReconnect() {
	_nextReconnectAttempt = std::chrono::steady_clock::now() + _reconnectBackoff;
	_reconnectBackoff = std::min(_reconnectBackoff * 2,
		std::chrono::milliseconds(30000));
}

seastar::future<> ClickHouseSink::stop() {
	_flushTimer.cancel();
	_capacityAvailable.broadcast();
	// Abort an active native insert first, then wait for its flush coroutine
	// to requeue the batch. Closing the connection immediately can discard
	// in-flight rows before the failure path persists them.
	if (_flushInProgress && _conn) {
		auto connection = std::move(_conn);
		try {
			co_await connection->close();
		} catch (...) {
		}
	}
	while (_flushInProgress) {
		co_await seastar::sleep(std::chrono::milliseconds(1));
	}
	co_await flush();
	if (_conn) {
		co_await _conn->close();
	}
}

uint64_t ClickHouseSink::getRowsInserted() const { return _rowsInserted; }

uint64_t ClickHouseSink::getBufferedRows() const {
	// A failed final queue rewrite must not leave a stale logical count
	// visible after the queue has become empty. Pending and in-flight rows are
	// tracked independently and remain authoritative.
	auto queuedRows = _bufferedBatches.empty() ? 0 : _bufferedBatchRows;
	return _pendingRows + queuedRows + _inFlightRows;
}

// Synchronous: encodes the record into this shard's pending batch and
// returns immediately. `frame`'s string_views must not be retained past
// this call - they point into transient parser buffers.
void ClickHouseSink::add(std::string_view tag, const StackLogFrame& frame) {
	const bool sampleEncode = _metrics && ((_encodeSampleCounter++ & 1023u) == 0);
	const auto encodeStarted = sampleEncode
		? std::chrono::steady_clock::now()
		: std::chrono::steady_clock::time_point{};
	if (!_columns.empty()) {
		addColumns(frame);
		if (sampleEncode) {
			_metrics->record_encode_sample_ns += std::chrono::duration_cast<
				std::chrono::nanoseconds>(
					std::chrono::steady_clock::now() - encodeStarted).count();
			++_metrics->record_encode_samples;
		}
		return;
	}
	_scratchBuffer = {};
	if (_encoding == FieldEncoding::Json) {
		encodeRecordJsonInto(_scratchBuffer, frame);
	} else {
		encodeRecordFlatText(_scratchBuffer, frame);
	}
	if (sampleEncode) {
		_metrics->record_encode_sample_ns += std::chrono::duration_cast<
			std::chrono::nanoseconds>(
				std::chrono::steady_clock::now() - encodeStarted).count();
		++_metrics->record_encode_samples;
	}
	auto size = _scratchBuffer.size();
	ClickHouseNative::putVarUInt(_payloadColumnData[_payloadColumnDataIdx], _scratchBuffer.size());
	_payloadColumnData[_payloadColumnDataIdx].append(
		_scratchBuffer.data(), _scratchBuffer.size());
	_scratchBuffer = {};
	_pendingRows++;
	_pendingBytes += size;
	if (_metrics) {
		_metrics->pending_rows = _pendingRows + _bufferedBatchRows + _inFlightRows;
		_metrics->backpressure_state = isOverloaded() ? 1 : 0;
	}
	if (_pendingBytes >= _maxBatchBytes) {
		triggerFlush();
	}
}

bool ClickHouseSink::isOverloaded() const {
	auto overloaded = _pendingBytes + _bufferedBatches.bytes() >= _backpressurePauseBytes;
	if (_metrics) _metrics->backpressure_state = overloaded ? 1 : 0;
	return overloaded;
}

seastar::future<> ClickHouseSink::waitForCapacity() {
	triggerFlush();
	auto wait_started = std::chrono::steady_clock::now();
	co_await _capacityAvailable.wait([this] {
		return _pendingBytes + _bufferedBatches.bytes() < _backpressureResumeBytes;
	});
	if (_metrics) {
		_metrics->backpressure_ns += std::chrono::duration_cast<
			std::chrono::nanoseconds>(
				std::chrono::steady_clock::now() - wait_started).count();
	}
}

// Multi-column mode: writes exactly one value for every configured
// column, preserving row alignment even when `frame` is missing a field
// (writes the type's zero value: empty string / 0 / false) or has it
// under a type that doesn't match the column (coerced to text/JSON for
// String columns, zero for Int64/Bool).
void ClickHouseSink::addColumns(const StackLogFrame& frame) {
	size_t bytes_added = 0;
	for (auto& col : _columns) {
		std::string& buf = col.buffers[_payloadColumnDataIdx];
		size_t before = buf.size();
		auto opt_elem = frame.find(col.source);
		switch (col.type) {
			case CHColumnType::String:
				if (opt_elem) {
					if (opt_elem->type == MsgPackType::String) {
						ClickHouseNative::putString(buf, opt_elem->val);
					} else {
						_scratchBuffer = {};
						if (col.encoding == FieldEncoding::Json) {
							detail::encodeValueAsJson(_scratchBuffer, *opt_elem);
						} else {
							detail::encodeValueAsFlatText(_scratchBuffer, *opt_elem);
						}
						ClickHouseNative::putString(buf, std::string_view(_scratchBuffer));
					}
				} else {
					ClickHouseNative::putVarUInt(buf, 0); // missing field: empty string
				}
				break;
			case CHColumnType::Int64:
				if (opt_elem && opt_elem->type == MsgPackType::Integer) {
					ClickHouseNative::putInt64(buf, opt_elem->as_int());
				} else {
					ClickHouseNative::putInt64(buf, 0); // missing or type mismatch
				}
				break;
			case CHColumnType::Bool: {
				uint8_t b = 0;
				if (opt_elem && opt_elem->type == MsgPackType::Boolean && !opt_elem->val.empty()) {
					b = (opt_elem->val[0] != 0) ? 1 : 0;
				}
				detail::appendChar(buf, static_cast<char>(b));
				break;
			}
			case CHColumnType::Float64: {
				double value = 0.0; // missing or type mismatch
				if (opt_elem && opt_elem->type == MsgPackType::Float) {
					value = opt_elem->as_float();
				} else if (opt_elem && opt_elem->type == MsgPackType::Integer) {
					value = static_cast<double>(opt_elem->as_int());
				}
				uint64_t bits;
				std::memcpy(&bits, &value, sizeof(bits));
				ClickHouseNative::putUInt64(buf, bits);
				break;
			}
		}
		bytes_added += buf.size() - before;
	}
	_pendingRows++;
	_pendingBytes += bytes_added;
	if (_metrics) {
		_metrics->pending_rows = _pendingRows + _bufferedBatchRows + _inFlightRows;
		_metrics->backpressure_state = isOverloaded() ? 1 : 0;
	}
	if (_pendingBytes >= _maxBatchBytes) {
		triggerFlush();
	}
}

seastar::future<> ClickHouseSink::flush() {
	// _conn only supports one query in flight at a time; without this guard
	// the periodic timer and a batch-size-triggered flush() from add() can
	// overlap and interleave their writes/reads on the same connection,
	// desyncing the wire protocol (seen as "unexpected EOF reading VarUInt").
	if (_flushInProgress) {
		co_return;
	}
	if (_pendingRows == 0 && _bufferedBatches.empty()) {
		co_return;
	}
	_flushInProgress = true;
	auto clearFlushInProgress = seastar::defer([this] {
		_flushInProgress = false;
	});
	if (!_conn) {
		// A size-triggered flush can run while the destination is down. Keep
		// the batch durable instead of leaving it in the active RAM buffer
		// until the next reconnect attempt.
		if (_pendingRows != 0) {
			ClickHouseNative::ColumnBatch pending;
			pending.rows = _pendingRows;
			auto idx = _payloadColumnDataIdx;
			_payloadColumnDataIdx = 1 - _payloadColumnDataIdx;
			if (_columns.empty()) {
				_payloadColumnData[_payloadColumnDataIdx] = {};
				pending.columns.push_back(ClickHouseNative::makePrebakedStringColumn(
					seastar::sstring(_targetColumn), std::move(_payloadColumnData[idx])));
			} else {
				for (auto& col : _columns) {
					switch (col.type) {
						case CHColumnType::String:
							pending.columns.push_back(ClickHouseNative::makePrebakedStringColumn(
								seastar::sstring(col.target), std::move(col.buffers[idx])));
							break;
						case CHColumnType::Int64:
							pending.columns.push_back(ClickHouseNative::makePrebakedIntColumn(
								seastar::sstring(col.target), seastar::sstring("Int64"),
								std::move(col.buffers[idx])));
							break;
						case CHColumnType::Bool:
							pending.columns.push_back(ClickHouseNative::makePrebakedBoolColumn(
								seastar::sstring(col.target), std::move(col.buffers[idx])));
							break;
						case CHColumnType::Float64:
							pending.columns.push_back(ClickHouseNative::makePrebakedRawColumn(
								seastar::sstring(col.target), seastar::sstring("Float64"),
								std::move(col.buffers[idx])));
							break;
					}
					col.buffers[idx] = {};
				}
			}
			// The active buffers have been detached. Reset only their
			// counters before the first await so records added while the
			// batch is being buffered remain accounted for.
			_pendingRows = 0;
			_pendingBytes = 0;
			// push() can throw (e.g. the in-memory/spill queue is at its
			// byte cap). Either way this batch's slot in the active buffer
			// is already vacated, so capacity must be released regardless
			// of outcome.
			try {
				co_await _bufferedBatches.push(serializeBatch(pending));
				_bufferedBatchRows += pending.rows;
			} catch (const std::exception& e) {
				fmt::print(stderr, "ClickHouse sink: dropping {} buffered rows "
					"for '{}' - buffered queue is full: {}\n",
					pending.rows, _table, e.what());
			} catch (...) {
				fmt::print(stderr, "ClickHouse sink: dropping {} buffered rows "
					"for '{}' - buffered queue is full\n", pending.rows, _table);
			}
			_capacityAvailable.broadcast();
		}
		co_return;
	}

	auto batch = seastar::make_lw_shared<ClickHouseNative::ColumnBatch>();
	bool retrying = !_bufferedBatches.empty();
	size_t batchBytes = 0;
	if (retrying) {
		auto record = _bufferedBatches.frontShared();
		batchBytes = record->size();
		bool invalid = false;
		try {
			*batch = deserializeBatch(record);
		} catch (const std::exception& e) {
			fmt::print(stderr, "ClickHouse sink: dropping invalid spilled batch: {}\n", e.what());
			invalid = true;
		}
		if (invalid) {
			co_await _bufferedBatches.pop();
			_bufferedBatchRows = 0;
			_bufferedBatches.forEach([this](const seastar::sstring& value) {
				try {
					_bufferedBatchRows += serializedBatchRows(value);
				} catch (...) {}
			});
			co_return;
		}
		_bufferedBatchRows -= batch->rows;
	} else {
		batch->rows = _pendingRows;
		batchBytes = _pendingBytes;
	}
	auto idx = _payloadColumnDataIdx;
	if (!retrying) _payloadColumnDataIdx = 1 - _payloadColumnDataIdx;

	if (!retrying && _columns.empty()) {
		_payloadColumnData[_payloadColumnDataIdx] = {};
		batch->columns.push_back(ClickHouseNative::makePrebakedStringColumn(
			seastar::sstring(_targetColumn), std::move(_payloadColumnData[idx])));
	} else if (!retrying) {
		// Attach all pre-baked per-column buffers to the batch and clear
		// them (capacity intact, zero reallocations) for the next cycle.
		for (auto& col : _columns) {
			switch (col.type) {
				case CHColumnType::String:
					batch->columns.push_back(ClickHouseNative::makePrebakedStringColumn(
						seastar::sstring(col.target), std::move(col.buffers[idx])));
					break;
				case CHColumnType::Int64:
					batch->columns.push_back(ClickHouseNative::makePrebakedIntColumn(
						seastar::sstring(col.target), seastar::sstring("Int64"), std::move(col.buffers[idx])));
					break;
				case CHColumnType::Bool:
					batch->columns.push_back(ClickHouseNative::makePrebakedBoolColumn(
						seastar::sstring(col.target), std::move(col.buffers[idx])));
					break;
				case CHColumnType::Float64:
					batch->columns.push_back(ClickHouseNative::makePrebakedRawColumn(
						seastar::sstring(col.target), seastar::sstring("Float64"),
						std::move(col.buffers[idx])));
					break;
			}
			col.buffers[idx] = {};
		}
	}

	if (!retrying) _pendingRows = 0;
	auto table = _table;
	_capacityAvailable.broadcast();
	auto rows = batch->rows;
	_inFlightRows = rows;
	if (_metrics) {
		++_metrics->flushes;
		_metrics->pending_rows = _pendingRows + _bufferedBatchRows + _inFlightRows;
	}
//	fmt::print(stderr, "ClickHouse sink: flushing {} rows ({})\n",
//		rows, retrying ? "buffered" : "pending");
	bool inserted = false;
	ClickHouseNative::InsertTiming insertTiming;
	std::exception_ptr insert_error;
	auto insert_started = std::chrono::steady_clock::now();
	try {
		if (_insertTimeout.count() > 0) {
			insertTiming = co_await seastar::with_timeout(
				std::chrono::steady_clock::now() + _insertTimeout,
				_conn->insertRows(_table, batch));
		} else {
			insertTiming = co_await _conn->insertRows(_table, batch);
		}
		inserted = true;
	} catch (...) {
		insert_error = std::current_exception();
	}
	_inFlightRows = 0;
	if (_metrics) {
		_metrics->insert_latency_ns += std::chrono::duration_cast<
			std::chrono::nanoseconds>(
				std::chrono::steady_clock::now() - insert_started).count();
		if (inserted) {
			_metrics->wire_build_ns += insertTiming.wire_build_ns;
			_metrics->wire_batch_rows += rows;
			_metrics->wire_batch_bytes += insertTiming.payload_bytes;
		}
	}
	if (insert_error) {
		if (_metrics) {
			++_metrics->flush_failures;
			++_metrics->retries;
			_metrics->connection_state = 0;
		}
		try {
			std::rethrow_exception(insert_error);
		} catch (const std::exception& e) {
			fmt::print(stderr, "ClickHouse sink: insert into '{}' failed: {}; "
				"connection lost\n", table, e.what());
		} catch (...) {
			fmt::print(stderr, "ClickHouse sink: insert into '{}' failed; "
				"connection lost\n", table);
		}
		auto connection = std::move(_conn);
		if (connection) {
			try {
				co_await connection->close();
			} catch (...) {
			}
		}
		scheduleReconnect();
	}
	if (inserted) {
//		fmt::print(stderr, "ClickHouse sink: inserted {} rows\n", rows);
		_rowsInserted += rows;
		if (_metrics) {
			_metrics->rows_inserted += rows;
			_metrics->connection_state = 1;
		}
		if (!retrying) _pendingBytes -= batchBytes;
		else {
			try {
				co_await _bufferedBatches.pop();
			} catch (...) {
				// The insert may already have committed. Keep the queue row
				// accounted for so it can be retried rather than getting stuck
				// with a permanently reduced buffered-row count.
				_bufferedBatchRows += rows;
				throw;
			}
		}
	} else {
		// Keep the exact failed batch. It is retried by the next timer tick;
		// importantly, rowsInserted is not advanced for failed delivery.
		if (!retrying) {
#if 0
			// Same reasoning as the no-connection branch above: push() can
			// throw if the buffered queue is full. _pendingRows/_pendingBytes
			// for this batch were already vacated (_pendingRows at line
			// above, _pendingBytes here) regardless of whether push()
			// durably keeps the batch or it has to be dropped.
			try {
				co_await _bufferedBatches.push(serializeBatch(batch));
				_bufferedBatchRows += rows;
			} catch (const std::exception& e) {
				fmt::print(stderr, "ClickHouse sink: dropping {} rows for '{}' "
					"- buffered queue is full: {}\n", rows, table, e.what());
			} catch (...) {
				fmt::print(stderr, "ClickHouse sink: dropping {} rows for '{}' "
					"- buffered queue is full\n", rows, table);
			}
			_pendingBytes = 0;
#else
			// The active batch was already moved out before the insert. Keep
			// the counters consistent even when persisting the failed batch
			// cannot complete.
			try {
				co_await _bufferedBatches.push(serializeBatch(*batch));
				_bufferedBatchRows += rows;
			} catch (const std::exception& e) {
				fmt::print(stderr, "ClickHouse sink: dropping {} rows for '{}' "
					"- buffered queue is full: {}\n", rows, table, e.what());
			} catch (...) {
				fmt::print(stderr, "ClickHouse sink: dropping {} rows for '{}' "
					"- buffered queue is full\n", rows, table);
			}
			_pendingBytes -= batchBytes;
#endif
		} else {
			_bufferedBatchRows += rows;
		}
	}
}

} // namespace RapidIngestor
