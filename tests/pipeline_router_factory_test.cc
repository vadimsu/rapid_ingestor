#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>

#include "seastar/core/app-template.hh"
#include "src/rapid_ingestor_listener.hh"

namespace {

struct MemoryState {
	size_t received = 0;
	int64_t last_n = -1;
	std::string sample_rate;
};

// Memory sinks by component id, for per-sink assertions.
std::unordered_map<std::string, MemoryState*> memory_states;

std::string plugin_config_field;

struct PluginState {
	RapidIngestor::PipelineOutputPort output;
	size_t received = 0;
};

void memory_process(RapidIngestor::PipelineExecutionPlan&, size_t, void* raw,
	std::string_view, const RapidIngestor::StackLogFrame& frame) {
	auto* state = static_cast<MemoryState*>(raw);
	++state->received;
	auto n = frame.find("n");
	state->last_n = n && n->type == RapidIngestor::MsgPackType::Integer
		? n->as_int() : -1;
	auto rate = frame.find("sample_rate");
	state->sample_rate = rate ? std::string(rate->val) : std::string();
}

void source_process(RapidIngestor::PipelineExecutionPlan& plan, size_t node,
	void*, std::string_view tag, const RapidIngestor::StackLogFrame& frame) {
	plan.emit(node, tag, frame);
}

RapidIngestor::PipelineComponentRegistry::Instance memory_factory(
	const RapidIngestor::PipelineComponent& component,
	const RapidIngestor::Sink*) {
	auto* state = new MemoryState;
	memory_states[std::string(std::string_view(component.id))] = state;
	std::shared_ptr<void> owner(state, [](void* raw) {
		delete static_cast<MemoryState*>(raw);
	});
	return {&memory_process, state, std::move(owner), nullptr, nullptr, nullptr,
		[](const void* raw) {
			return static_cast<const MemoryState*>(raw)->received;
		}};
}

bool plugin_init(RapidIngestor::PluginInfo& info) {
	info.name = "test_plugin";
	info.apiVersion = "1";
	info.capabilities.acceptsRecords = true;
	info.capabilities.supportsBackpressure = true;
	return info.core.pluginApiVersion == 1 &&
		info.core.supportsMaterializedRecords;
}

void plugin_bind(void* raw, const RapidIngestor::PluginContext& context) {
	static_cast<PluginState*>(raw)->output = context.output();
}

void plugin_process(void* raw, const RapidIngestor::InternalRecordView& record,
	const RapidIngestor::PluginContext&) {
	auto* state = static_cast<PluginState*>(raw);
	++state->received;
	state->output.emit(record);
}

RapidIngestor::PipelineComponentRegistry::Instance plugin_factory(
	const nlohmann::json& config) {
	plugin_config_field = config.value("field", "");
	auto* state = new PluginState;
	std::shared_ptr<void> owner(state, [](void* raw) {
		delete static_cast<PluginState*>(raw);
	});
	return {nullptr, state, std::move(owner), nullptr, nullptr, nullptr, nullptr,
		&plugin_process, &plugin_bind};
}

// A transform as the configuration loader builds it: the JSON plus the
// output ports it declares.
RapidIngestor::PipelineComponent transform(const char* id, const char* type,
	std::vector<seastar::sstring> inputs, const char* config) {
	RapidIngestor::PipelineComponent component{id, type, std::move(inputs)};
	component.plugin_config = nlohmann::json::parse(config);
	for (auto& [name, tag] :
		RapidIngestor::describeTransform(type, component.plugin_config)) {
		component.output_ports.emplace_back(name, tag);
	}
	return component;
}

RapidIngestor::Sink sink(const char* id) {
	RapidIngestor::Sink result;
	result.id = id;
	return result;
}

size_t received(const char* id) {
	return memory_states.at(id)->received;
}

RapidIngestor::StackLogFrame frame(std::string_view status) {
	RapidIngestor::StackLogFrame value;
	value.count = 1;
	value.elements[0] = {
		RapidIngestor::MsgPackType::String, "status", status};
	return value;
}

RapidIngestor::StackLogFrame integer_frame(int32_t attempts) {
	static thread_local char value[sizeof(attempts)];
	value[0] = static_cast<char>((attempts >> 24) & 0xff);
	value[1] = static_cast<char>((attempts >> 16) & 0xff);
	value[2] = static_cast<char>((attempts >> 8) & 0xff);
	value[3] = static_cast<char>(attempts & 0xff);
	RapidIngestor::StackLogFrame result;
	result.count = 1;
	result.elements[0] = {
		RapidIngestor::MsgPackType::Integer, "attempts",
		std::string_view(value, sizeof(value))};
	return result;
}

RapidIngestor::StackLogFrame boolean_frame(bool enabled) {
	static thread_local char value;
	value = enabled ? 1 : 0;
	RapidIngestor::StackLogFrame result;
	result.count = 1;
	result.elements[0] = {
		RapidIngestor::MsgPackType::Boolean, "enabled",
		std::string_view(&value, 1)};
	return result;
}

}

int run_tests() {
	using namespace RapidIngestor;

	PipelineComponentRegistry components;
	components.registerType("forward", &source_process);
	components.registerType("opentelemetry", &source_process);
	components.registerType("custom_source", &source_process);
	registerBuiltinTransforms(components);
	components.registerFactory("memory_sink", &memory_factory);
	components.registerPlugin("custom_plugin", &plugin_init, &plugin_factory);
	PipelinePortRegistry ports;

	auto plugin_info = components.pluginInfo("custom_plugin");
	if (!plugin_info || plugin_info->name != "test_plugin" ||
		!plugin_info->capabilities.supportsBackpressure) {
		std::cerr << "plugin metadata was not registered\n";
		return 1;
	}

	InternalMetricsSource metrics_source;
	ComponentMetricsRegistry shared_metrics(&metrics_source);
	PipelineGraph metrics_graph;
	metrics_graph.add({"fluent_forward_in", "forward", {}});
	metrics_graph.validate();
	auto second_metrics_graph = metrics_graph;
	PipelineRouter first_metrics_router({}, std::move(metrics_graph),
		"fluent_forward_in", &metrics_source, shared_metrics, components, ports);
	PipelineRouter second_metrics_router({}, std::move(second_metrics_graph),
		"fluent_forward_in", &metrics_source, shared_metrics, components, ports);

	PipelineComponent plugin_component{"plugin", "custom_plugin", {}};
	plugin_component.plugin_config = {{"field", "status"}};
	auto plugin_instance = components.create(plugin_component, nullptr);
	if (plugin_config_field != "status" || !plugin_instance.pluginProcess) {
		std::cerr << "plugin factory did not receive its configuration\n";
		return 1;
	}

	ports.registerPort("opentelemetry", "traces", "otel.trace");

	PipelineGraph plugin_graph;
	plugin_graph.add({"source", "opentelemetry", {}});
	PipelineComponent plugin_node{"plugin_node", "custom_plugin", {"source"}};
	plugin_node.plugin_config = {{"field", "status"}};
	plugin_graph.add(std::move(plugin_node));
	plugin_graph.add({"plugin_sink", "memory_sink", {"plugin_node"}});
	plugin_graph.validate();
	Sink plugin_sink;
	plugin_sink.id = "plugin_sink";
	PipelineRouter plugin_router({plugin_sink}, std::move(plugin_graph),
		"source", components, ports);
	plugin_router.add("otel.trace", frame("plugin"));
	if (plugin_router.rowsInserted() != 1) {
		std::cerr << "plugin output handle did not emit to downstream sink\n";
		return 1;
	}

	PipelineGraph graph;
	graph.add({"source", "opentelemetry", {}});
	graph.add({"keep_errors", "filter", {"source.traces"}, "status", "error"});
	graph.add({"keep_errors_again", "filter", {"keep_errors"},
		"status", "error"});
	graph.add({"sink_a", "memory_sink", {"keep_errors_again"}});
	graph.add({"sink_b", "memory_sink", {"keep_errors_again"}});
	graph.validate();

	Sink sink_a;
	sink_a.id = "sink_a";
	Sink sink_b;
	sink_b.id = "sink_b";
	PipelineRouter router({sink_a, sink_b}, std::move(graph), "source",
		components, ports);

	router.add("otel.trace", frame("ok"));
	if (router.rowsInserted() != 0) {
		std::cerr << "non-matching record reached a sink\n";
		return 1;
	}

	router.add("otel.trace", frame("error"));
	if (router.rowsInserted() != 2) {
		std::cerr << "matching record did not fan out to both sinks\n";
		return 1;
	}

	PipelineGraph typed_graph;
	typed_graph.add({"source", "opentelemetry", {}});
	typed_graph.add({"keep_attempts", "filter", {"source.traces"},
		"attempts", {}, 42, false, PipelineFilterValueKind::Integer});
	typed_graph.add({"typed_sink", "memory_sink", {"keep_attempts"}});
	typed_graph.validate();
	Sink typed_sink;
	typed_sink.id = "typed_sink";
	PipelineRouter typed_router({typed_sink}, std::move(typed_graph), "source",
		components, ports);
	typed_router.add("otel.trace", integer_frame(41));
	typed_router.add("otel.trace", integer_frame(42));
	if (typed_router.rowsInserted() != 1) {
		std::cerr << "integer filter did not match through router\n";
		return 1;
	}

	PipelineGraph boolean_graph;
	boolean_graph.add({"source", "opentelemetry", {}});
	boolean_graph.add({"keep_enabled", "filter", {"source.traces"},
		"enabled", {}, 0, true, PipelineFilterValueKind::Boolean});
	boolean_graph.add({"boolean_sink", "memory_sink", {"keep_enabled"}});
	boolean_graph.validate();
	Sink boolean_sink;
	boolean_sink.id = "boolean_sink";
	PipelineRouter boolean_router({boolean_sink}, std::move(boolean_graph), "source",
		components, ports);
	boolean_router.add("otel.trace", boolean_frame(false));
	boolean_router.add("otel.trace", boolean_frame(true));
	if (boolean_router.rowsInserted() != 1) {
		std::cerr << "boolean filter did not match through router\n";
		return 1;
	}

	PipelinePortRegistry custom_ports;
	custom_ports.registerPort("custom_source", "events", "custom.events");
	PipelineGraph custom_graph;
	custom_graph.add({"source", "custom_source", {}});
	custom_graph.add({"custom_sink", "memory_sink", {"source.events"}});
	custom_graph.validate();
	Sink custom_sink;
	custom_sink.id = "custom_sink";
	PipelineRouter custom_router({custom_sink}, std::move(custom_graph), "source",
		components, custom_ports);
	custom_router.add("custom.events", frame("custom"));
	if (custom_router.rowsInserted() != 1) {
		std::cerr << "custom registered port did not route\n";
		return 1;
	}

	PipelineGraph route_graph;
	route_graph.add({"source", "opentelemetry", {}});
	PipelineComponent route{"branch", "route", {"source.traces"}};
	route.route_rules = {
		{"errors", "route.errors", "status", "error", 0, false,
			PipelineFilterValueKind::String},
		{"ok", "route.ok", "status", "ok", 0, false,
			PipelineFilterValueKind::String}};
	route.output_ports = {
		{"errors", "route.errors"}, {"ok", "route.ok"}};
	route_graph.add(std::move(route));
	route_graph.add({"error_sink", "memory_sink", {"branch.errors"}});
	route_graph.add({"ok_sink", "memory_sink", {"branch.ok"}});
	route_graph.validate();
	Sink error_sink;
	error_sink.id = "error_sink";
	Sink ok_sink;
	ok_sink.id = "ok_sink";
	PipelineRouter route_router({error_sink, ok_sink}, std::move(route_graph),
		"source", components, ports);
	route_router.add("otel.trace", frame("error"));
	route_router.add("otel.trace", frame("ok"));
	if (route_router.rowsInserted() != 2) {
		std::cerr << "route transform did not select named branches\n";
		return 1;
	}

	// A record that matches no route goes to `_unmatched` and nowhere else;
	// a consumer of the bare route id keeps receiving matched records only.
	PipelineGraph unmatched_graph;
	unmatched_graph.add({"source", "opentelemetry", {}});
	unmatched_graph.add(transform("split", "route", {"source.traces"},
		R"json({"route": {"errors": ".status == \"error\""}})json"));
	unmatched_graph.add({"errors_only", "memory_sink", {"split.errors"}});
	unmatched_graph.add({"rest", "memory_sink", {"split._unmatched"}});
	unmatched_graph.add({"matched", "memory_sink", {"split"}});
	unmatched_graph.validate();
	PipelineRouter unmatched_router(
		{sink("errors_only"), sink("rest"), sink("matched")},
		std::move(unmatched_graph), "source", components, ports);
	unmatched_router.add("otel.trace", frame("error"));
	unmatched_router.add("otel.trace", frame("ok"));
	unmatched_router.add("otel.trace", frame("ok"));
	if (received("errors_only") != 1 || received("rest") != 2 ||
		received("matched") != 1) {
		std::cerr << "route did not isolate unmatched records\n";
		return 1;
	}

	// remap: converted records leave on the default output, failed ones on
	// `dropped` when rerouted, or unmodified when errors are not dropped.
	PipelineGraph remap_graph;
	remap_graph.add({"source", "opentelemetry", {}});
	remap_graph.add(transform("strict", "remap", {"source.traces"},
		R"json({"source": ".n = to_int!(.status)", "drop_on_error": true,
			"reroute_dropped": true})json"));
	remap_graph.add(transform("lenient", "remap", {"source.traces"},
		R"json({"source": ".n = to_int!(.status)"})json"));
	remap_graph.add({"converted", "memory_sink", {"strict"}});
	remap_graph.add({"failed", "memory_sink", {"strict.dropped"}});
	remap_graph.add({"passthrough", "memory_sink", {"lenient"}});
	remap_graph.validate();
	PipelineRouter remap_router(
		{sink("converted"), sink("failed"), sink("passthrough")},
		std::move(remap_graph), "source", components, ports);
	remap_router.add("otel.trace", frame("7"));
	if (received("converted") != 1 || received("failed") != 0 ||
		memory_states.at("converted")->last_n != 7 ||
		memory_states.at("passthrough")->last_n != 7) {
		std::cerr << "remap did not convert the record\n";
		return 1;
	}
	remap_router.add("otel.trace", frame("not a number"));
	if (received("converted") != 1 || received("failed") != 1 ||
		received("passthrough") != 2 ||
		memory_states.at("passthrough")->last_n != -1) {
		std::cerr << "remap did not apply its error policy\n";
		return 1;
	}

	PipelineGraph volume_graph;
	volume_graph.add({"source", "opentelemetry", {}});
	volume_graph.add(transform("sampled", "sample", {"source.traces"},
		R"json({"rate": 2})json"));
	volume_graph.add(transform("limited", "throttle", {"source.traces"},
		R"json({"threshold": 2, "window_secs": 3600})json"));
	volume_graph.add({"sample_out", "memory_sink", {"sampled"}});
	volume_graph.add({"throttle_out", "memory_sink", {"limited"}});
	volume_graph.validate();
	PipelineRouter volume_router({sink("sample_out"), sink("throttle_out")},
		std::move(volume_graph), "source", components, ports);
	for (int i = 0; i < 5; ++i) {
		volume_router.add("otel.trace", frame("ok"));
	}
	if (received("sample_out") != 3 ||
		memory_states.at("sample_out")->sample_rate != "2" ||
		received("throttle_out") != 2) {
		std::cerr << "sample or throttle did not limit the stream\n";
		return 1;
	}

	std::cout << "pipeline router factory tests passed\n";
	return 0;
}

int main(int argc, char** argv) {
	seastar::app_template app;
	return app.run(argc, argv, [] {
		if (run_tests() != 0) {
			return seastar::make_exception_future<>(
				std::runtime_error("pipeline router factory test failed"));
		}
		return seastar::make_ready_future<>();
	});
}
