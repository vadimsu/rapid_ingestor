#include <iostream>
#include <memory>
#include <stdexcept>

#include "seastar/core/app-template.hh"
#include "src/rapid_ingestor_listener.hh"

namespace {

struct MemoryState {
	size_t received = 0;
};

struct FilterState {
	RapidIngestor::PipelineStringFilter predicate;
};

std::string plugin_config_field;

struct PluginState {
	RapidIngestor::PipelineOutputPort output;
	size_t received = 0;
};

void memory_process(RapidIngestor::PipelineExecutionPlan&, size_t, void* raw,
	std::string_view, const RapidIngestor::StackLogFrame&) {
	++static_cast<MemoryState*>(raw)->received;
}

void source_process(RapidIngestor::PipelineExecutionPlan& plan, size_t node,
	void*, std::string_view tag, const RapidIngestor::StackLogFrame& frame) {
	plan.emit(node, tag, frame);
}

void filter_process(RapidIngestor::PipelineExecutionPlan& plan, size_t node,
	void* raw, std::string_view tag, const RapidIngestor::StackLogFrame& frame) {
	if (static_cast<const FilterState*>(raw)->predicate.matches(frame)) {
		plan.emit(node, tag, frame);
	}
}

RapidIngestor::PipelineComponentRegistry::Instance memory_factory(
	const RapidIngestor::PipelineComponent&, const RapidIngestor::Sink*) {
	auto* state = new MemoryState;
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

RapidIngestor::PipelineComponentRegistry::Instance filter_factory(
	const RapidIngestor::PipelineComponent& component, const RapidIngestor::Sink*) {
	auto* state = new FilterState{
		{std::string(component.filter_field),
			std::string(component.filter_equals),
			component.filter_integer,
			component.filter_boolean,
			component.filter_kind}};
	std::shared_ptr<void> owner(state, [](void* raw) {
		delete static_cast<FilterState*>(raw);
	});
	return {&filter_process, state, std::move(owner), nullptr, nullptr, nullptr,
		nullptr};
}

void route_process(RapidIngestor::PipelineExecutionPlan& plan, size_t node,
	void* raw, std::string_view, const RapidIngestor::StackLogFrame& value) {
	auto* route = static_cast<const RapidIngestor::PipelineRoute*>(raw);
	for (const auto& rule : route->rules) {
		if (route->matches(rule, value)) {
			plan.emit(node, rule.tag, value);
		}
	}
}

RapidIngestor::PipelineComponentRegistry::Instance route_factory(
	const RapidIngestor::PipelineComponent& component,
	const RapidIngestor::Sink*) {
	auto* state = new RapidIngestor::PipelineRoute{component.route_rules};
	std::shared_ptr<void> owner(state, [](void* raw) {
		delete static_cast<RapidIngestor::PipelineRoute*>(raw);
	});
	return {&route_process, state, std::move(owner), nullptr, nullptr, nullptr,
		nullptr};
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
	components.registerFactory("filter", &filter_factory);
	components.registerFactory("route", &route_factory);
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
