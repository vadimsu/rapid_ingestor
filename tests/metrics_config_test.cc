#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

#include "seastar/core/app-template.hh"
#include "seastar/core/seastar.hh"
#include "src/rapid_ingestor_config.hh"

namespace {
std::string make_config(const std::string& suffix, bool complete) {
	const auto path = "metrics_config_test_" +
		std::to_string(static_cast<long long>(::getpid())) + "_" + suffix + ".json";
	std::ofstream out(path);
	out << R"({"sources":{"metrics":{"type":"internal_metrics",
		"collection_interval":5,"include":["rapid_ingestor_*"],
		"exclude":["rapid_ingestor_secret"],"shard_label":"worker"}},
		"sinks":{)";
	if (complete) {
		out << R"("prom":{"type":"prometheus_exporter",
			"address":"0.0.0.0","port":19090,"path":"/custom-metrics"})";
	} else {
		out << R"("prom":{"type":"clickhouse","inputs":["metrics"],"table":"events"})";
	}
	out << "}}";
	return path;
}

seastar::future<> check(const std::string& path, bool should_succeed) {
	auto config = seastar::make_lw_shared<RapidIngestor::Config>(path);
	return config->read().then_wrapped([config, path, should_succeed](auto result) {
		std::remove(path.c_str());
		if (result.failed() != !should_succeed) {
			return seastar::make_exception_future<>(
				std::runtime_error("metrics configuration validation mismatch"));
		}
		if (should_succeed) {
			const auto* source = config->getInternalMetricsSource();
			const auto* sink = config->getPrometheusExporterSink();
			if (!source || !sink || source->collection_interval != 5 ||
				source->include.size() != 1 || source->exclude.size() != 1 ||
				source->shard_label != "worker" || sink->address != "0.0.0.0" ||
				sink->port != 19090 || sink->path != "/custom-metrics") {
				return seastar::make_exception_future<>(
					std::runtime_error("metrics configuration values were not preserved"));
			}
		}
		return seastar::make_ready_future<>();
	});
}

}

int main(int argc, char** argv) {
	seastar::app_template app;
	return app.run(argc, argv, [] {
		auto valid = make_config("valid", true);
		auto invalid = make_config("invalid", false);
		return check(valid, true).then([invalid] {
			return check(invalid, false);
		}).then_wrapped([](auto result) {
			result.get();
			std::cout << "metrics configuration tests passed\n";
			return seastar::make_ready_future<>();
		});
	});
}
