#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

#include "nlohmann/json.hpp"
#include "seastar/core/file.hh"
#include "seastar/core/seastar.hh"
#include "src/rapid_ingestor_config.hh"
#include "seastar/core/app-template.hh"

namespace {

using namespace RapidIngestor;

std::string write_config(const std::string& suffix, const std::string& equals) {
	std::string path = "/tmp/rapid_ingestor_config_pipeline_" +
		std::to_string(static_cast<long long>(::getpid())) + "_" + suffix + ".json";
	std::ofstream output(path);
	if (!output) {
		throw std::runtime_error("failed to create temporary configuration");
	}
	output << R"({
		"sources": {
			"source": {
				"type": "opentelemetry",
				"grpc": {"address": "127.0.0.1:4317"},
				"ports": {
					"traces": "otel.trace",
					"custom": "custom.events"
				}
			}
		},
		"transforms": {
			"filter": {
				"type": "filter",
				"inputs": ["source.traces"],
				"condition": {
					"field": "value",
					"equals": )" << equals << R"(
				}
			}
		},
		"sinks": {
			"sink": {
				"type": "clickhouse",
				"inputs": ["filter"],
				"table": "events"
			}
		}
	})";
	return path;
}

std::string write_route_config() {
	std::string path = "/tmp/rapid_ingestor_config_pipeline_" +
		std::to_string(static_cast<long long>(::getpid())) + "_route.json";
	nlohmann::json config;
	config["schema_version"] = 1;
	config["sources"]["source"] = {
		{"type", "opentelemetry"},
		{"grpc", {{"address", "127.0.0.1:4317"}}}};
	config["transforms"]["branch"]["type"] = "route";
	config["transforms"]["branch"]["inputs"] = {"source.traces"};
	config["transforms"]["branch"]["routes"]["errors"]["field"] = "status";
	config["transforms"]["branch"]["routes"]["errors"]["equals"] = "error";
	config["transforms"]["branch"]["routes"]["ok"]["field"] = "status";
	config["transforms"]["branch"]["routes"]["ok"]["equals"] = "ok";
	config["sinks"]["sink"]["type"] = "clickhouse";
	config["sinks"]["sink"]["inputs"] = {"branch.errors"};
	config["sinks"]["sink"]["table"] = "events";
	config["sinks"]["sink"]["columns"] = nlohmann::json::array({
		{{"source", "payload"}, {"target_column", "payload"}, {"type", "string"}},
		{{"source", "service.name"}, {"target_column", "service_name"},
			{"type", "string"}}
	});
	std::ofstream output(path);
	if (!output) {
		throw std::runtime_error("failed to create route configuration");
	}
	output << config.dump();
	return path;
}

seastar::future<> read_config(const std::string& path, bool expect_failure,
	PipelineFilterValueKind expected_kind) {
	auto config = seastar::make_lw_shared<Config>(path);
	return config->read().then_wrapped(
		[config, path, expect_failure, expected_kind](auto result) {
			std::remove(path.c_str());
			if (result.failed() != expect_failure) {
				return seastar::make_exception_future<>(
					std::runtime_error("configuration success/failure mismatch"));
			}
			if (result.failed()) {
				return seastar::make_ready_future<>();
			}
			const auto& components = config->getPipeline().components();
			if (components.size() != 3 ||
				components[0].output_ports.size() != 2 ||
				components[1].filter_kind != expected_kind) {
				return seastar::make_exception_future<>(
					std::runtime_error("typed filter was not preserved"));
			}
			return seastar::make_ready_future<>();
		});
}

seastar::future<> read_route_config(const std::string& path) {
		auto config = seastar::make_lw_shared<Config>(path);
		return config->read().then_wrapped(
			[config, path](auto result) {
				std::remove(path.c_str());
				if (result.failed()) {
					return seastar::make_exception_future<>(
						std::runtime_error("route configuration failed to parse"));
				}
				const auto& components = config->getPipeline().components();
				if (components.size() != 3 ||
					components[1].route_rules.size() != 2 ||
					// errors, ok and the implicit _unmatched port
					components[1].output_ports.size() != 3 ||
					config->schemaVersion() != 1 ||
					config->getSinks()[0].columns.size() != 2) {
					return seastar::make_exception_future<>(
						std::runtime_error("route configuration was not preserved"));
				}
				return seastar::make_ready_future<>();
			});
}

std::string write_transforms_config(const std::string& suffix,
	const std::string& remap_source) {
	std::string path = "/tmp/rapid_ingestor_config_pipeline_" +
		std::to_string(static_cast<long long>(::getpid())) + "_" + suffix + ".json";
	nlohmann::json config;
	config["sources"]["source"] = {
		{"type", "opentelemetry"},
		{"grpc", {{"address", "127.0.0.1:4317"}}}};
	auto& transforms = config["transforms"];
	transforms["a_keep"] = {{"type", "filter"}, {"inputs", {"source.logs"}},
		{"condition", ".severity != \"DEBUG\" && exists(.trace_id)"}};
	transforms["b_shape"] = {{"type", "remap"}, {"inputs", {"a_keep"}},
		{"source", remap_source}, {"reroute_dropped", true}};
	transforms["c_split"] = {{"type", "route"}, {"inputs", {"b_shape"}},
		{"route", {{"errors", {{"type", "vrl"},
			{"source", ".severity == \"ERROR\""}}}}}};
	transforms["d_sample"] = {{"type", "sample"},
		{"inputs", {"c_split._unmatched"}}, {"rate", 10},
		{"key_field", "trace_id"}};
	transforms["e_limit"] = {{"type", "throttle"}, {"inputs", {"d_sample"}},
		{"threshold", 100}, {"window_secs", 1},
		{"key_field", "{{ service.name }}"}};
	config["sinks"]["sink"] = {{"type", "clickhouse"},
		{"inputs", {"c_split.errors", "e_limit", "b_shape.dropped"}},
		{"table", "events"}};
	std::ofstream output(path);
	if (!output) {
		throw std::runtime_error("failed to create transforms configuration");
	}
	output << config.dump();
	return path;
}

// `expected_error` empty: the configuration must load. Otherwise loading
// must fail with a message that starts with it.
seastar::future<> read_transforms_config(const std::string& path,
	std::string expected_error) {
	auto config = seastar::make_lw_shared<Config>(path);
	return config->read().then_wrapped(
		[config, path, expected_error](auto result) {
			std::remove(path.c_str());
			if (result.failed()) {
				std::string message;
				try {
					std::rethrow_exception(result.get_exception());
				} catch (const std::exception& error) {
					message = error.what();
				}
				if (expected_error.empty() ||
					message.rfind(expected_error, 0) != 0) {
					return seastar::make_exception_future<>(std::runtime_error(
						"unexpected transform configuration error: " + message));
				}
				return seastar::make_ready_future<>();
			}
			const auto& components = config->getPipeline().components();
			if (!expected_error.empty() || components.size() != 7 ||
				components[2].output_ports.size() != 1 ||
				components[2].output_ports[0].first != "dropped" ||
				components[3].output_ports.size() != 2) {
				return seastar::make_exception_future<>(std::runtime_error(
					"transform configuration was not preserved"));
			}
			return seastar::make_ready_future<>();
		});
}

std::string write_future_schema_config() {
	auto path = "/tmp/rapid_ingestor_config_pipeline_" +
			std::to_string(static_cast<long long>(::getpid())) + "_future.json";
	nlohmann::json config;
	config["schema_version"] = 2;
	config["sources"]["source"] = {
			{"type", "opentelemetry"},
			{"grpc", {{"address", "127.0.0.1:4317"}}}};
	config["sinks"]["sink"] = {
			{"type", "clickhouse"},
			{"inputs", {"source"}},
			{"table", "events"}};
	std::ofstream output(path);
	if (!output) {
			throw std::runtime_error("failed to create future-schema configuration");
	}
	output << config.dump();
	return path;
}

std::string write_tls_config() {
	std::string path = "/tmp/rapid_ingestor_config_pipeline_" +
		std::to_string(static_cast<long long>(::getpid())) + "_tls.json";
	nlohmann::json config;
	config["sources"]["source"] = {
		{"type", "TLS"},
		{"payload_protocol", "forward"},
		{"transport", "tls"},
		{"address", "127.0.0.1:24224"},
		{"certificate", "/tmp/server.crt"},
		{"key", "/tmp/server.key"},
		{"trusted", "/tmp/ca.crt"}};
	config["sinks"]["sink"]["type"] = "clickhouse";
	config["sinks"]["sink"]["inputs"] = {"source"};
	config["sinks"]["sink"]["table"] = "events";
	config["sinks"]["sink"]["tls"] = true;
	config["sinks"]["sink"]["tls_ca"] = "/tmp/clickhouse-ca.crt";
	config["sinks"]["sink"]["tls_cert"] = "/tmp/clickhouse-client.crt";
	config["sinks"]["sink"]["tls_key"] = "/tmp/clickhouse-client.key";
	config["sinks"]["sink"]["tls_server_name"] = "clickhouse.example";
	config["sinks"]["sink"]["username_file"] =
		"/tmp/rapid_ingestor_test_clickhouse_username";
	config["sinks"]["sink"]["password_env"] =
		"RAPID_INGESTOR_TEST_CLICKHOUSE_PASSWORD";
	{
		std::ofstream credentials(
			"/tmp/rapid_ingestor_test_clickhouse_username");
		credentials << "file-user\n";
	}
	std::ofstream output(path);
	if (!output) {
		throw std::runtime_error("failed to create TLS configuration");
	}
	output << config.dump();
	return path;
}

seastar::future<> read_tls_config(const std::string& path) {
	auto config = seastar::make_lw_shared<Config>(path);
	return config->read().then_wrapped(
		[config, path](auto result) {
			std::remove(path.c_str());
			if (result.failed()) {
				return seastar::make_exception_future<>(
					std::runtime_error("TLS configuration failed to parse"));
			}
			const auto& source = config->getSources()[0];
			if (source.protocol != "forward" ||
				source.cert != "/tmp/server.crt" ||
				source.key != "/tmp/server.key" ||
				source.trusted != "/tmp/ca.crt") {
				return seastar::make_exception_future<>(
					std::runtime_error("TLS source configuration was not preserved"));
			}
			const auto& sink = config->getSinks()[0];
			if (!sink.tls ||
				sink.tls_ca != "/tmp/clickhouse-ca.crt" ||
				sink.tls_cert != "/tmp/clickhouse-client.crt" ||
				sink.tls_key != "/tmp/clickhouse-client.key" ||
				sink.tls_server_name != "clickhouse.example") {
				return seastar::make_exception_future<>(
					std::runtime_error("ClickHouse TLS configuration was not preserved"));
			}
			if (sink.username != "file-user" || sink.password != "env-password") {
				return seastar::make_exception_future<>(
					std::runtime_error("ClickHouse credential injection was not preserved"));
			}
			std::remove("/tmp/rapid_ingestor_test_clickhouse_username");
			return seastar::make_ready_future<>();
		});
}

}

int main(int argc, char** argv) {
	seastar::app_template app;
	return app.run(argc, argv, [] {
		::setenv("RAPID_INGESTOR_TEST_CLICKHOUSE_PASSWORD",
			"env-password", 1);
		auto string_path = write_config("string", "\"ok\"");
		auto integer_path = write_config("integer", "42");
		auto boolean_path = write_config("boolean", "true");
		auto missing_path = write_config("missing", "null");
		auto unsupported_path = write_config("unsupported", "[]");
		auto route_path = write_route_config();
		auto future_schema_path = write_future_schema_config();
		auto tls_path = write_tls_config();
		auto transforms_path = write_transforms_config("transforms",
			".service = del(.\"service.name\")\n.attempts = to_int!(.attempts)");
		auto invalid_transforms_path = write_transforms_config(
			"invalid_transforms", ".service = unknown(.x)");

		return read_config(string_path, false, PipelineFilterValueKind::String)
			.then([integer_path] {
				return read_config(integer_path, false,
					PipelineFilterValueKind::Integer);
			}).then([boolean_path] {
				return read_config(boolean_path, false,
					PipelineFilterValueKind::Boolean);
			}).then([missing_path] {
				return read_config(missing_path, true,
					PipelineFilterValueKind::String);
			}).then([unsupported_path] {
				return read_config(unsupported_path, true,
					PipelineFilterValueKind::String);
			}).then([route_path] {
				return read_route_config(route_path);
			}).then([future_schema_path] {
				return read_config(future_schema_path, true,
					PipelineFilterValueKind::String);
			}).then([tls_path] {
				return read_tls_config(tls_path);
			}).then([transforms_path] {
				return read_transforms_config(transforms_path, {});
			}).then([invalid_transforms_path] {
				return read_transforms_config(invalid_transforms_path,
					"transforms.b_shape: source: VRL error at line 1, column 12:");
			}).then_wrapped([](auto result) {
				result.get();
				std::cout << "configuration pipeline tests passed\n";
				return seastar::make_ready_future<>();
			});
	});
}
