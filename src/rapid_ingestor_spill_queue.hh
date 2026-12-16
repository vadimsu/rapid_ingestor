#pragma once

#include <cstdint>
#include <cstring>
#include <deque>
#include <exception>
#include <filesystem>
#include <stdexcept>
#include <string_view>
#include <utility>

#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sstring.hh>

namespace RapidIngestor {

// A checksummed, append-only opaque-byte FIFO. File operations are performed
// through Seastar's asynchronous file API; records remain cached in memory
// while the queue is active so the sink can retry synchronously.
class PersistentSpillQueue {
public:
	PersistentSpillQueue(std::filesystem::path path, size_t max_bytes)
		: _path(std::move(path)), _max_bytes(max_bytes) {}

	PersistentSpillQueue(const PersistentSpillQueue&) = delete;

	bool enabled() const { return !_path.empty(); }
	bool empty() const { return _records.empty(); }
	size_t size() const { return _records.size(); }
	size_t bytes() const { return _bytes; }
	size_t maxBytes() const { return _max_bytes; }

	template <typename Func>
	void forEach(Func&& func) const {
		for (const auto& record : _records) {
			func(*record);
		}
	}

	seastar::future<> recover() {
		if (!enabled()) {
			co_return;
		}

		_records.clear();
		_bytes = 0;
		_needsRewrite = false;
		auto parent = _path.parent_path();
		if (!parent.empty()) {
			co_await seastar::recursive_touch_directory(parent.string());
		}

		auto file = co_await seastar::open_file_dma(
			_path.string(), seastar::open_flags::rw | seastar::open_flags::create);
		std::exception_ptr error;
		try {
			auto file_size = co_await file.size();
			if (file_size != 0) {
				auto contents = co_await file.dma_read_exactly<char>(0, file_size);
				parse(contents.get(), contents.size());
			}
		} catch (...) {
			error = std::current_exception();
		}
		co_await file.close();
		if (error) {
			std::rethrow_exception(error);
		}

		// Rewrite through Seastar I/O to remove an incomplete or corrupt tail.
		co_await rewrite();
	}

	seastar::future<> push(seastar::sstring value) {
		if (_max_bytes && value.size() > _max_bytes - _bytes) {
			throw std::length_error("spill queue capacity exceeded");
		}
		// With no configured path the queue is still used as an in-memory
		// FIFO (see ClickHouseSink::flush()), just without durability across
		// restarts - skip the file I/O rather than opening an empty path.
		if (enabled()) {
			if (_needsRewrite) {
				co_await rewrite();
			}
			auto record = seastar::make_lw_shared<seastar::sstring>(std::move(value));
			co_await append(*record);
			_records.push_back(std::move(record));
			_bytes += _records.back()->size();
		} else {
			auto record = seastar::make_lw_shared<seastar::sstring>(std::move(value));
			_records.push_back(std::move(record));
			_bytes += _records.back()->size();
		}
	}

	const seastar::sstring& front() const {
		if (_records.empty()) {
			throw std::out_of_range("empty spill queue");
		}
		return *_records.front();
	}

	seastar::lw_shared_ptr<const seastar::sstring> frontShared() const {
		if (_records.empty()) {
			throw std::out_of_range("empty spill queue");
		}
		return _records.front();
	}

	seastar::future<> pop() {
		if (_records.empty()) {
			co_return;
		}
		if (_records.size() == 1) {
			auto record = std::move(_records.front());
			_records.pop_front();
			_bytes = 0;
			try {
				co_await rewrite();
			} catch (...) {
				// Keep the acknowledged record available for retry if the
				// durable removal failed. The file may be partially updated,
				// so force a rewrite before the next append.
				_records.push_front(std::move(record));
				_bytes = _records.front()->size();
				_needsRewrite = true;
				throw;
			}
		} else {
			_bytes -= _records.front()->size();
			_records.pop_front();
			_needsRewrite = true;
		}
	}

private:
	static constexpr uint32_t magic = 0x52535131; // RSQ1

	static uint32_t get32(const char* p) {
		return uint32_t(uint8_t(p[0])) |
			(uint32_t(uint8_t(p[1])) << 8) |
			(uint32_t(uint8_t(p[2])) << 16) |
			(uint32_t(uint8_t(p[3])) << 24);
	}

	static void put32(char* out, uint32_t value) {
		for (unsigned i = 0; i != 4; ++i) {
			out[i] = static_cast<char>(value);
			value >>= 8;
		}
	}

	static uint32_t checksum(std::string_view value) {
		uint32_t hash = 2166136261u;
		for (unsigned char c : value) {
			hash ^= c;
			hash *= 16777619u;
		}
		return hash;
	}

	static size_t alignSize(size_t value) {
		constexpr size_t alignment = 4096;
		return (value + alignment - 1) & ~(alignment - 1);
	}

	void parse(const char* data, size_t size) {
		size_t offset = 0;
		while (size - offset >= 12) {
			const char* header = data + offset;
			if (get32(header) != magic) {
				break;
			}
			auto length = get32(header + 4);
			if (_max_bytes &&
				(length > _max_bytes || length > _max_bytes - _bytes)) {
				break;
			}
			if (length > size - offset - 12) {
				break;
			}
			std::string_view value(data + offset + 12, length);
			if (checksum(value) != get32(header + 8)) {
				break;
			}
			_records.emplace_back(
				seastar::make_lw_shared<seastar::sstring>(value.data(), value.size()));
			_bytes += length;
			const auto logical_size = 12 + length;
			const auto padded_size = alignSize(logical_size);
			bool padded = padded_size <= size - offset;
			for (size_t i = logical_size; padded && i < padded_size; ++i) {
				padded = data[offset + i] == '\0';
			}
			offset += padded ? padded_size : logical_size;
		}
	}

	static seastar::future<> writeRecord(
		seastar::file& file, uint64_t position, std::string_view value) {
		auto size = alignSize(12 + value.size());
		seastar::temporary_buffer<char> buffer(size);
		std::memset(buffer.get_write(), 0, size);
		auto* data = buffer.get_write();
		put32(data, magic);
		put32(data + 4, static_cast<uint32_t>(value.size()));
		put32(data + 8, checksum(value));
		std::memcpy(data + 12, value.data(), value.size());
		auto written = co_await file.dma_write(
			position, buffer.get(), buffer.size());
		if (written != buffer.size()) {
			throw std::runtime_error("short write to spill queue");
		}
	}

	seastar::future<> append(std::string_view value) {
		auto file = co_await seastar::open_file_dma(
			_path.string(), seastar::open_flags::rw | seastar::open_flags::create);
		std::exception_ptr error;
		try {
			auto position = co_await file.size();
			co_await writeRecord(file, position, value);
			co_await file.flush();
		} catch (...) {
			error = std::current_exception();
		}
		co_await file.close();
		if (error) {
			std::rethrow_exception(error);
		}
	}

	seastar::future<> rewrite() {
		if (!enabled()) {
			co_return;
		}
		auto file = co_await seastar::open_file_dma(
			_path.string(),
			seastar::open_flags::rw | seastar::open_flags::create |
				seastar::open_flags::truncate);
		std::exception_ptr error;
		try {
			uint64_t position = 0;
			for (const auto& value : _records) {
				co_await writeRecord(file, position, *value);
				position += alignSize(12 + value->size());
			}
			co_await file.flush();
		} catch (...) {
			error = std::current_exception();
		}
		co_await file.close();
		if (error) {
			std::rethrow_exception(error);
		}
		_needsRewrite = false;
	}

	std::filesystem::path _path;
	size_t _max_bytes;
	std::deque<seastar::lw_shared_ptr<seastar::sstring>> _records;
	size_t _bytes = 0;
	bool _needsRewrite = false;
};

} // namespace RapidIngestor
