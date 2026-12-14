#include <cassert>
#include <filesystem>
#include <cstring>

#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/app-template.hh>

#include "src/rapid_ingestor_spill_queue.hh"

seastar::future<> run_test() {
	const std::filesystem::path path = ".spill_queue_test.data";
	std::error_code ignored;
	std::filesystem::remove(path, ignored);
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		co_await queue.recover();
		co_await queue.push("first");
		co_await queue.push(std::string("second\0value", 12));
		assert(queue.size() == 2 && queue.bytes() == 17);
	}
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		co_await queue.recover();
		assert(queue.front() == "first");
		co_await queue.pop();
		assert(queue.front() == std::string("second\0value", 12));
		co_await queue.pop();
		assert(queue.empty());
	}
	{
		auto file = co_await seastar::open_file_dma(
			path.string(), seastar::open_flags::rw | seastar::open_flags::create);
		auto position = co_await file.size();
		seastar::temporary_buffer<char> tail(4096);
		std::memset(tail.get_write(), 0, tail.size());
		std::memcpy(tail.get_write(), "partial tail", 12);
		co_await file.dma_write(position, tail.get(), tail.size());
		co_await file.flush();
		co_await file.close();
	}
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		co_await queue.recover();
		assert(queue.empty());
	}
	{
		// An empty path (spill_path unset) must behave as an in-memory-only
		// FIFO: push()/pop() must not touch the filesystem at all, so they
		// must not throw even though the path is empty.
		RapidIngestor::PersistentSpillQueue queue(std::filesystem::path{}, 64);
		assert(!queue.enabled());
		co_await queue.recover();
		co_await queue.push("first");
		co_await queue.push(std::string("second\0value", 12));
		assert(queue.size() == 2 && queue.bytes() == 17);
		assert(queue.front() == "first");
		co_await queue.pop();
		assert(queue.front() == std::string("second\0value", 12));
		co_await queue.pop();
		assert(queue.empty());
	}
	std::filesystem::remove(path, ignored);
	co_return;
}

int main(int argc, char** argv) {
	seastar::app_template app;
	return app.run(argc, argv, [] {
		return run_test();
	});
}
