#pragma once

#include <cstddef>
#include <deque>
#include <utility>

namespace RapidIngestor {

// FIFO storage for sink work that could not be delivered. The payload type is
// deliberately generic; the sink supplies the byte size used for capacity and
// backpressure accounting.
template <typename T>
class SinkBuffer {
public:
	explicit SinkBuffer(size_t max_bytes)
		: _maxBytes(max_bytes) {}

	bool canAccept(size_t bytes) const {
		return bytes <= _maxBytes - _bytes;
	}

	void push(T value, size_t bytes) {
		_entries.push_back(Entry{std::move(value), bytes});
		_bytes += bytes;
	}

	void pushFront(T value, size_t bytes) {
		_entries.push_front(Entry{std::move(value), bytes});
		_bytes += bytes;
	}

	T takeFront(size_t& bytes) {
		auto entry = std::move(_entries.front());
		_entries.pop_front();
		_bytes -= entry.bytes;
		bytes = entry.bytes;
		return std::move(entry.value);
	}

	bool empty() const { return _entries.empty(); }
	size_t bytes() const { return _bytes; }
	size_t size() const { return _entries.size(); }

private:
	struct Entry {
		T value;
		size_t bytes;
	};

	std::deque<Entry> _entries;
	size_t _maxBytes;
	size_t _bytes = 0;
};

} // namespace RapidIngestor
