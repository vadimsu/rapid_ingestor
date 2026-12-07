#include <chrono>
#include <limits>
#include <stdexcept>

#include "seastar/core/app-template.hh"
#include "src/rapid_ingestor_connection.hh"

namespace {

using RapidIngestor::InputAdmission;
using RapidIngestor::InputSizeLimit;

void check(bool condition, const char* message) {
	if (!condition) {
		throw std::runtime_error(message);
	}
}

seastar::future<> test_connection_limit() {
	auto admission = seastar::make_shared<InputAdmission>(2, 0, 0);
	check(admission->try_acquire(), "first connection was rejected");
	check(admission->try_acquire(), "second connection was rejected");
	check(!admission->try_acquire(), "connection limit was not enforced");
	admission->release();
	check(admission->try_acquire(), "released connection slot was not reusable");
	admission->release();
	admission->release();
	check(admission->try_acquire(), "connection limit accounting underflowed");
	admission->release();
	return seastar::make_ready_future<>();
}

seastar::future<> test_input_size_limit() {
	InputSizeLimit limit(100);
	limit.accept(60);
	limit.accept(40);
	bool rejected = false;
	try {
		limit.accept(1);
	} catch (const std::length_error&) {
		rejected = true;
	}
	check(rejected, "input size limit accepted bytes beyond its budget");

	InputSizeLimit unlimited(0);
	unlimited.accept(std::numeric_limits<size_t>::max());
	unlimited.accept(1);
	return seastar::make_ready_future<>();
}

seastar::future<> test_unlimited_connections() {
	auto admission = seastar::make_shared<InputAdmission>(0, 0, 0);
	for (size_t i = 0; i < 4096; ++i) {
		check(admission->try_acquire(), "unlimited connection mode rejected a connection");
	}
	for (size_t i = 0; i < 4096; ++i) {
		admission->release();
	}
	return seastar::make_ready_future<>();
}

seastar::future<> test_unlimited_rate() {
	auto admission = seastar::make_shared<InputAdmission>(0, 0, 0);
	auto started = std::chrono::steady_clock::now();
	return admission->consume(1024 * 1024).then(
		[started] {
			auto elapsed = std::chrono::steady_clock::now() - started;
			check(elapsed < std::chrono::seconds(1),
				"unlimited rate limiter unexpectedly delayed input");
			return seastar::make_ready_future<>();
		});
}

seastar::future<> test_rate_limit_and_burst() {
	// The initial burst is available immediately. The additional bytes must
	// wait for tokens to be refilled at the configured sustained rate.
	auto admission = seastar::make_shared<InputAdmission>(
		0, 1000000, 100000);
	return admission->consume(100000).then(
		[admission] {
			auto started = std::chrono::steady_clock::now();
			return admission->consume(110000).then(
				[started] {
					auto elapsed = std::chrono::steady_clock::now() - started;
					check(elapsed >= std::chrono::milliseconds(5),
						"rate limiter did not enforce sustained rate");
					return seastar::make_ready_future<>();
				});
		});
}

seastar::future<> run_tests() {
	return test_connection_limit()
		.then(test_input_size_limit)
		.then(test_unlimited_connections)
		.then(test_unlimited_rate)
		.then(test_rate_limit_and_burst);
}

} // namespace

int main(int argc, char** argv) {
	seastar::app_template app;
	return app.run(argc, argv, [] {
		return run_tests().then([] {
			fmt::print("admission control tests passed\n");
		});
	});
}
