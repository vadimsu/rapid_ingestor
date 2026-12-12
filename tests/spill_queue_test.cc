#include <cassert>
#include <filesystem>
#include <fstream>
#include <string>

#include "src/rapid_ingestor_spill_queue.hh"

int main() {
	const std::filesystem::path path = ".spill_queue_test.data";
	std::filesystem::remove(path);
	std::filesystem::remove(path.string() + ".rewrite");
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		queue.push("first");
		queue.push(std::string("second\0value", 12));
		assert(queue.size() == 2 && queue.bytes() == 17);
	}
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		queue.recover();
		assert(queue.front() == "first");
		queue.pop();
		assert(queue.front() == std::string("second\0value", 12));
		queue.pop();
		assert(queue.empty());
	}
	{
		std::ofstream out(path, std::ios::binary | std::ios::app);
		out << "partial tail";
	}
	{
		RapidIngestor::PersistentSpillQueue queue(path, 64);
		queue.recover();
		assert(queue.empty());
	}
	std::filesystem::remove(path);
	std::filesystem::remove(path.string() + ".rewrite");
	return 0;
}
