#include <iostream>
#include <string>

#include "src/rapid_ingestor_record.hh"

namespace {

struct TestBacking final : RapidIngestor::RecordBacking {
	explicit TestBacking(size_t bytes) : _bytes(bytes) {}

	size_t retainedBytes() const noexcept override { return _bytes; }

private:
	size_t _bytes;
};

RapidIngestor::StackLogFrame makeFrame(std::string_view value) {
	RapidIngestor::StackLogFrame frame;
	frame.elements[0] = {
		.type = RapidIngestor::MsgPackType::String,
		.key = "status",
		.val = value};
	frame.count = 1;
	return frame;
}

} // namespace

int main() {
	using namespace RapidIngestor;

	std::string value = "error";
	auto frame = makeFrame(value);
	auto backing = seastar::make_shared<TestBacking>(4096);
	InternalRecordView input{
		.signal = TelemetrySignal::Logs,
		.source = "forward",
		.tag = "app.logs",
		.fields = frame,
		.backing = backing};

	auto retained = OwnedRecord::retain(input);
	if (!retained.isRetained() || retained.retainedBytes() != 4096 ||
		retained.fields().find("status")->val != "error") {
		std::cerr << "retained record did not preserve its backing contract\n";
		return 1;
	}

	auto materialized = OwnedRecord::materialize(input);
	value = "changed";
	if (materialized.isRetained() || materialized.retainedBytes() != 0 ||
		materialized.fields().find("status")->val != "error") {
		std::cerr << "materialized record did not detach field storage\n";
		return 1;
	}

	auto fallbackFrame = makeFrame("fallback");
	auto fallback = OwnedRecord::retain(InternalRecordView{
		.signal = TelemetrySignal::Logs,
		.source = "forward",
		.tag = "app.logs",
		.fields = fallbackFrame});
	if (fallback.isRetained() ||
		fallback.fields().find("status")->val != "fallback") {
		std::cerr << "retention without a backing owner was not materialized\n";
		return 1;
	}

	if (retained.view().source != "forward" ||
		retained.view().tag != "app.logs") {
		std::cerr << "owned record metadata was not preserved\n";
		return 1;
	}

	std::cout << "record ownership checks passed\n";
	return 0;
}
