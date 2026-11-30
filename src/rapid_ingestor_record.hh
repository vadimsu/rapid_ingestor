#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <seastar/core/shared_ptr.hh>

#include "rapid_ingestor_message_parser.hh"

namespace RapidIngestor {

// An opaque lifetime token for immutable storage referenced by a borrowed
// record. The storage implementation is deliberately hidden from record
// consumers; only the retained byte count is part of this contract.
struct RecordBacking {
	virtual ~RecordBacking() = default;
	virtual size_t retainedBytes() const noexcept = 0;
};

using RecordBackingRef = seastar::shared_ptr<const RecordBacking>;

struct InternalRecordView {
	TelemetrySignal signal = TelemetrySignal::Logs;
	std::string_view source;
	std::string_view tag;
	const StackLogFrame& fields;
	RecordBackingRef backing;

	size_t retainedBytes() const noexcept {
		return backing ? backing->retainedBytes() : 0;
	}
};

// An owned record can either retain immutable parser storage or materialize
// the fields into private strings. Retention is cheap but may keep unrelated
// records in the same input buffer alive; materialization avoids that cost.
class OwnedRecord {
public:
	static OwnedRecord retain(const InternalRecordView& view) {
		if (!view.backing) {
			return materialize(view);
		}
		OwnedRecord result;
		result._signal = view.signal;
		result._source.assign(view.source);
		result._tag.assign(view.tag);
		result._fields = view.fields;
		result._backing = view.backing;
		result._retainedBytes = view.retainedBytes();
		return result;
	}

	static OwnedRecord materialize(const InternalRecordView& view) {
		OwnedRecord result;
		result._signal = view.signal;
		result._source.assign(view.source);
		result._tag.assign(view.tag);
		result._keys.reserve(view.fields.count);
		result._values.reserve(view.fields.count);

		for (size_t i = 0; i < view.fields.count; ++i) {
			const auto& source = view.fields.elements[i];
			result._keys.emplace_back(source.key);
			result._values.emplace_back(source.val);
			auto& target = result._fields.elements[result._fields.count++];
			target = source;
			target.key = result._keys.back();
			target.val = result._values.back();
		}
		return result;
	}

	OwnedRecord(OwnedRecord&&) noexcept = default;
	OwnedRecord& operator=(OwnedRecord&&) noexcept = default;
	OwnedRecord(const OwnedRecord&) = delete;
	OwnedRecord& operator=(const OwnedRecord&) = delete;

	TelemetrySignal signal() const noexcept { return _signal; }
	std::string_view source() const noexcept { return _source; }
	std::string_view tag() const noexcept { return _tag; }
	const StackLogFrame& fields() const noexcept { return _fields; }
	bool isRetained() const noexcept { return static_cast<bool>(_backing); }
	size_t retainedBytes() const noexcept { return _retainedBytes; }

	InternalRecordView view() const noexcept {
		return InternalRecordView{
			.signal = _signal,
			.source = _source,
			.tag = _tag,
			.fields = _fields,
			.backing = _backing};
	}

private:
	OwnedRecord() = default;

	TelemetrySignal _signal = TelemetrySignal::Logs;
	std::string _source;
	std::string _tag;
	StackLogFrame _fields;
	std::vector<std::string> _keys;
	std::vector<std::string> _values;
	RecordBackingRef _backing;
	size_t _retainedBytes = 0;
};

} // namespace RapidIngestor
