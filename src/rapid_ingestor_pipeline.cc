#include "rapid_ingestor_pipeline.hh"

#include <algorithm>
#include <chrono>
#include <functional>
#include <stdexcept>
#include <unordered_set>

#include <seastar/core/lowres_clock.hh>

#include "rapid_ingestor_transforms.hh"

namespace RapidIngestor {

namespace {
bool metric_pattern_matches(std::string_view value, std::string_view pattern) {
	auto star = pattern.find('*');
	if (star == std::string_view::npos) {
		return value == pattern;
	}
	return value.substr(0, star) == pattern.substr(0, star) &&
		value.size() >= star &&
		value.substr(value.size() - (pattern.size() - star - 1)) ==
			pattern.substr(star + 1);
}
}

void ComponentMetricsRegistry::configure(const InternalMetricsSource* source) {
	_include.clear();
	_exclude.clear();
	if (source) {
		for (const auto& value : source->include) {
			_include.emplace_back(value);
		}
		for (const auto& value : source->exclude) {
			_exclude.emplace_back(value);
		}
	}
	_configured = source != nullptr;
}

bool ComponentMetricsRegistry::enabled(std::string_view component) const {
	if (!_configured) {
		return false;
	}
	auto included = _include.empty() ||
		std::any_of(_include.begin(), _include.end(),
			[component](const auto& pattern) {
				return metric_pattern_matches(component, pattern);
			});
	auto excluded = std::any_of(_exclude.begin(), _exclude.end(),
		[component](const auto& pattern) {
			return metric_pattern_matches(component, pattern);
		});
	return included && !excluded;
}

void ComponentMetricsRegistry::registerComponent(std::string_view component,
	bool is_source, bool is_sink) {
	if (component.empty() || !enabled(component) ||
		_entries.find(std::string(component)) != _entries.end()) {
		return;
	}
	auto value = std::make_unique<Entry>();
	value->counters.is_source = is_source;
	value->counters.is_sink = is_sink;
	auto group = seastar::sstring("component_") + seastar::sstring(component);
	std::vector<seastar::metrics::metric_definition> definitions;
	definitions.push_back(seastar::metrics::make_counter("dispatched_total",
		[value = value.get()] { return value->counters.dispatched; }));
	definitions.push_back(seastar::metrics::make_counter("sink_records_total",
		[value = value.get()] { return value->counters.sink_records; }));
	if (is_source) {
		definitions.push_back(seastar::metrics::make_counter("messages_received_total",
			[value = value.get()] { return value->counters.messages_received; }));
		definitions.push_back(seastar::metrics::make_counter("bytes_received_total",
			[value = value.get()] { return value->counters.bytes_received; }));
		definitions.push_back(seastar::metrics::make_counter("parse_failures_total",
			[value = value.get()] { return value->counters.parse_failures; }));
		definitions.push_back(seastar::metrics::make_gauge("active_connections",
			[value = value.get()] { return value->counters.active_connections; }));
		definitions.push_back(seastar::metrics::make_counter("disconnects_total",
			[value = value.get()] { return value->counters.disconnects; }));
		definitions.push_back(seastar::metrics::make_gauge("unparsed_bytes",
			[value = value.get()] { return value->counters.unparsed_bytes; }));
	} else if (is_sink) {
		definitions.push_back(seastar::metrics::make_counter("rows_accepted_total",
			[value = value.get()] { return value->counters.sink_records; }));
		definitions.push_back(seastar::metrics::make_counter("rows_inserted_total",
			[value = value.get()] { return value->counters.rows_inserted; }));
		definitions.push_back(seastar::metrics::make_gauge("rows_pending",
			[value = value.get()] { return value->counters.pending_rows; }));
		definitions.push_back(seastar::metrics::make_counter("flush_total",
			[value = value.get()] { return value->counters.flushes; }));
		definitions.push_back(seastar::metrics::make_counter("flush_failures_total",
			[value = value.get()] { return value->counters.flush_failures; }));
		definitions.push_back(seastar::metrics::make_counter("retry_total",
			[value = value.get()] { return value->counters.retries; }));
		definitions.push_back(seastar::metrics::make_counter("insert_latency_nanoseconds_total",
			[value = value.get()] { return value->counters.insert_latency_ns; }));
		definitions.push_back(seastar::metrics::make_counter(
			"record_encode_sample_nanoseconds_total",
			[value = value.get()] { return value->counters.record_encode_sample_ns; }));
		definitions.push_back(seastar::metrics::make_counter(
			"record_encode_samples_total",
			[value = value.get()] { return value->counters.record_encode_samples; }));
		definitions.push_back(seastar::metrics::make_counter(
			"wire_build_nanoseconds_total",
			[value = value.get()] { return value->counters.wire_build_ns; }));
		definitions.push_back(seastar::metrics::make_counter(
			"wire_batch_rows_total",
			[value = value.get()] { return value->counters.wire_batch_rows; }));
		definitions.push_back(seastar::metrics::make_counter(
			"wire_batch_bytes_total",
			[value = value.get()] { return value->counters.wire_batch_bytes; }));
		definitions.push_back(seastar::metrics::make_counter("backpressure_nanoseconds_total",
			[value = value.get()] { return value->counters.backpressure_ns; }));
		definitions.push_back(seastar::metrics::make_gauge("connection_state",
			[value = value.get()] { return value->counters.connection_state; }));
		definitions.push_back(seastar::metrics::make_gauge("backpressure_state",
			[value = value.get()] { return value->counters.backpressure_state; }));
	} else {
		definitions.push_back(seastar::metrics::make_counter("records_received_total",
			[value = value.get()] { return value->counters.records_received; }));
		definitions.push_back(seastar::metrics::make_counter("records_matched_total",
			[value = value.get()] { return value->counters.records_matched; }));
		definitions.push_back(seastar::metrics::make_counter("records_dropped_total",
			[value = value.get()] { return value->counters.records_dropped; }));
		definitions.push_back(seastar::metrics::make_counter("records_emitted_total",
			[value = value.get()] { return value->counters.records_emitted; }));
		definitions.push_back(seastar::metrics::make_counter("processing_errors_total",
			[value = value.get()] { return value->counters.processing_errors; }));
	}
	value->metrics.add_group(group, std::move(definitions));
	_entries.emplace(component, std::move(value));
}

ComponentMetricsRegistry::MetricsHandle* ComponentMetricsRegistry::handle(
	std::string_view component) {
	auto it = _entries.find(std::string(component));
	return it == _entries.end() ? nullptr : &it->second->counters;
}

void PipelineOutputPort::emit(const InternalRecordView& record) const {
	if (!_plan) {
		throw std::logic_error("attempted to emit through an unbound output port");
	}
	_plan->emit(_source,
		_tag.empty() ? record.tag : std::string_view(_tag), record.fields);
}

const PipelineOutputPort& PluginContext::output() const {
	return output({});
}

const PipelineOutputPort& PluginContext::output(std::string_view name) const {
	auto it = _outputs.find(std::string(name));
	if (it == _outputs.end()) {
		throw std::invalid_argument(fmt::format(
			"plugin output port '{}' is not bound", name));
	}
	return it->second;
}

void PipelineExecutionPlan::bindOutputs(size_t source,
	std::unordered_map<std::string, PipelineOutputPort> outputs) {
	_nodes[source].plugin_context.setOutputs(std::move(outputs));
}

void PipelineComponentRegistry::registerType(
	seastar::sstring type, PipelineProcessFn process) {
	if (!process || type.empty()) {
		throw std::invalid_argument("pipeline component registration is invalid");
	}
	if (!_factories.emplace(std::move(type), process).second) {
		throw std::invalid_argument("duplicate pipeline component registration");
	}
}

void PipelineComponentRegistry::registerFactory(
	seastar::sstring type, FactoryFn factory) {
	if (!factory || type.empty()) {
		throw std::invalid_argument("pipeline component factory is invalid");
	}
	if (!_component_factories.emplace(std::move(type), factory).second) {
		throw std::invalid_argument("duplicate pipeline component factory");
	}
}

void PipelineComponentRegistry::registerPlugin(
	seastar::sstring type, PluginInitFn init, PluginFactoryFn factory) {
	if (type.empty() || !init || !factory ||
		_factories.contains(type) ||
		_component_factories.contains(type) ||
		_plugin_factories.contains(type)) {
		throw std::invalid_argument("invalid or duplicate plugin registration");
	}

	PluginInfo info{
		.type = type,
		.name = type,
		.core = CoreCapabilities{}};
	if (!init(info)) {
		throw std::invalid_argument(fmt::format(
			"plugin '{}' rejected core capabilities", type));
	}
	if (info.type != type || info.name.empty() || info.apiVersion.empty()) {
		throw std::invalid_argument(fmt::format(
			"plugin '{}' returned invalid plugin metadata", type));
	}
	_plugins.emplace(type, info);
	_plugin_factories.emplace(std::move(type), factory);
}

PipelineProcessFn PipelineComponentRegistry::processFor(
	std::string_view type) const {
	auto it = _factories.find(seastar::sstring(type));
	return it == _factories.end() ? nullptr : it->second;
}

bool PipelineComponentRegistry::hasType(std::string_view type) const {
	auto key = seastar::sstring(type);
	return _factories.find(key) != _factories.end() ||
		_component_factories.find(key) != _component_factories.end() ||
		_plugin_factories.find(key) != _plugin_factories.end();
}

const PluginInfo* PipelineComponentRegistry::pluginInfo(
	std::string_view type) const {
	auto it = _plugins.find(seastar::sstring(type));
	return it == _plugins.end() ? nullptr : &it->second;
}

PipelineComponentRegistry::Instance PipelineComponentRegistry::create(
	const PipelineComponent& component, const Sink* config) const {
	auto plugin = _plugin_factories.find(component.type);
	if (plugin != _plugin_factories.end()) {
		return plugin->second(component.plugin_config);
	}
	auto factory = _component_factories.find(component.type);
	if (factory != _component_factories.end()) {
		return factory->second(component, config);
	}
	auto process = processFor(component.type);
	if (!process) {
		throw std::invalid_argument(fmt::format(
			"runtime component type '{}' is not registered", component.type));
	}
	return {process, nullptr, {}, nullptr, nullptr, nullptr, nullptr};
}

void PipelinePortRegistry::registerPort(
	seastar::sstring component_type, seastar::sstring name,
	seastar::sstring tag) {
	if (name.empty() || tag.empty() ||
		!_tags.emplace(
			fmt::format("{}\x1f{}", component_type, name), std::move(tag)).second) {
		throw std::invalid_argument("duplicate or invalid pipeline port registration");
	}
}

void PipelinePortRegistry::registerPort(
	seastar::sstring name, seastar::sstring tag) {
	registerPort({}, std::move(name), std::move(tag));
}

std::optional<seastar::sstring> PipelinePortRegistry::tagFor(
	std::string_view component_type, std::string_view name) const {
	auto it = _tags.find(fmt::format("{}\x1f{}", component_type, name));
	if (it == _tags.end()) {
		it = _tags.find(fmt::format("\x1f{}", name));
	}
	if (it == _tags.end()) {
		return std::nullopt;
	}
	return it->second;
}

namespace {

void forward_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void*, std::string_view tag, const StackLogFrame& frame) {
	plan.emit(node, tag, frame);
}

void filter_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void* raw_state, std::string_view tag, const StackLogFrame& frame) {
	auto* filter = static_cast<FilterTransform*>(raw_state);
	if (filter->matches(frame)) {
		if (auto* metrics = plan.metrics(node)) ++metrics->records_matched;
		plan.emit(node, tag, frame);
	} else if (auto* metrics = plan.metrics(node)) {
		++metrics->records_dropped;
	}
}

void route_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void* raw_state, std::string_view, const StackLogFrame& frame) {
	auto* route = static_cast<RouteTransform*>(raw_state);
	route->arena.reset();
	bool matched = false;
	for (const auto& candidate : route->routes) {
		if (candidate.condition.check(frame, route->arena)) {
			if (auto* metrics = plan.metrics(node)) ++metrics->records_matched;
			plan.emit(node, candidate.tag, frame);
			matched = true;
		}
	}
	if (matched) {
		return;
	}
	if (!route->reroute_unmatched ||
		plan.emitPort(node, RouteTransform::UNMATCHED_TAG, frame) == 0) {
		if (auto* metrics = plan.metrics(node)) ++metrics->records_dropped;
	}
}

void remap_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void* raw_state, std::string_view tag, const StackLogFrame& frame) {
	auto* remap = static_cast<RemapTransform*>(raw_state);
	remap->arena.reset();
	// The program edits a copy of the field index; field values are not
	// copied. The untouched `frame` is what a failed record is forwarded as.
	StackLogFrame work = frame;
	switch (remap->program.run(work, remap->arena)) {
		case Vrl::Outcome::Ok:
			if (auto* metrics = plan.metrics(node)) ++metrics->records_matched;
			plan.emitDefault(node, tag, work);
			return;
		case Vrl::Outcome::Error:
			if (auto* metrics = plan.metrics(node)) ++metrics->processing_errors;
			if (!remap->drop_on_error) {
				plan.emitDefault(node, tag, frame);
				return;
			}
			break;
		case Vrl::Outcome::Abort:
			if (!remap->drop_on_abort) {
				plan.emitDefault(node, tag, frame);
				return;
			}
			break;
	}
	if (auto* metrics = plan.metrics(node)) ++metrics->records_dropped;
	if (remap->reroute_dropped) {
		plan.emitPort(node, RemapTransform::DROPPED_TAG, frame);
	}
}

void sample_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void* raw_state, std::string_view tag, const StackLogFrame& frame) {
	auto* sample = static_cast<SampleTransform*>(raw_state);
	switch (sample->decide(frame)) {
		case SampleTransform::Decision::Excluded:
			plan.emit(node, tag, frame);
			return;
		case SampleTransform::Decision::Sampled:
			if (auto* metrics = plan.metrics(node)) ++metrics->records_matched;
			if (sample->annotates()) {
				StackLogFrame annotated = frame;
				sample->annotate(annotated);
				plan.emit(node, tag, annotated);
			} else {
				plan.emit(node, tag, frame);
			}
			return;
		case SampleTransform::Decision::Dropped:
			if (auto* metrics = plan.metrics(node)) ++metrics->records_dropped;
			return;
	}
}

void throttle_pipeline_record(PipelineExecutionPlan& plan, size_t node,
	void* raw_state, std::string_view tag, const StackLogFrame& frame) {
	auto* throttle = static_cast<ThrottleTransform*>(raw_state);
	const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
		seastar::lowres_clock::now().time_since_epoch()).count();
	if (throttle->admit(frame, static_cast<uint64_t>(now))) {
		if (auto* metrics = plan.metrics(node)) ++metrics->records_matched;
		plan.emit(node, tag, frame);
	} else if (auto* metrics = plan.metrics(node)) {
		++metrics->records_dropped;
	}
}

void sink_pipeline_record(PipelineExecutionPlan&,
	size_t, void* state, std::string_view tag, const StackLogFrame& frame) {
	static_cast<ClickHouseSink*>(state)->add(tag, frame);
}

seastar::future<> clickhouse_start(void* state) {
	return static_cast<ClickHouseSink*>(state)->start();
}

seastar::future<> clickhouse_stop(void* state) {
	return static_cast<ClickHouseSink*>(state)->stop();
}

void clickhouse_set_metrics(void* state, ComponentMetricsHandle* metrics) {
	static_cast<ClickHouseSink*>(state)->setMetrics(metrics);
}

bool clickhouse_overloaded(const void* state) {
	return static_cast<const ClickHouseSink*>(state)->isOverloaded();
}

seastar::future<> clickhouse_wait(void* state) {
	return static_cast<ClickHouseSink*>(state)->waitForCapacity();
}

uint64_t clickhouse_rows(const void* state) {
	return static_cast<const ClickHouseSink*>(state)->getRowsInserted();
}

uint64_t clickhouse_buffered_rows(const void* state) {
	return static_cast<const ClickHouseSink*>(state)->getBufferedRows();
}

struct ClickHouseOwner {
	seastar::lw_shared_ptr<ClickHouseSink> sink;
};

PipelineComponentRegistry::Instance clickhouse_factory(
	const PipelineComponent&, const Sink* config) {
	if (!config) {
		throw std::invalid_argument("ClickHouse factory requires sink configuration");
	}
	auto* owner = new ClickHouseOwner{
		seastar::make_lw_shared<ClickHouseSink>(*config)};
	std::shared_ptr<void> lifetime(owner, [](void* value) {
		delete static_cast<ClickHouseOwner*>(value);
	});
	return {&sink_pipeline_record, owner->sink.get(), std::move(lifetime),
		&clickhouse_start, &clickhouse_overloaded, &clickhouse_wait,
		&clickhouse_rows, nullptr, nullptr, &clickhouse_buffered_rows,
		&clickhouse_stop, &clickhouse_set_metrics};
}

template <typename Transform>
PipelineComponentRegistry::Instance transform_instance(
	PipelineProcessFn process, const PipelineComponent& component,
	const nlohmann::json& config) {
	Transform* state = nullptr;
	try {
		state = new Transform(config);
	} catch (const std::exception& error) {
		throw std::invalid_argument(fmt::format(
			"transforms.{}: {}", component.id, error.what()));
	}
	std::shared_ptr<void> lifetime(state, [](void* value) {
		delete static_cast<Transform*>(value);
	});
	return {process, state, std::move(lifetime),
		nullptr, nullptr, nullptr, nullptr};
}

nlohmann::json equality_predicate(std::string_view field,
	PipelineFilterValueKind kind, std::string_view text, int64_t integer,
	bool boolean) {
	nlohmann::json predicate = nlohmann::json::object();
	predicate["field"] = std::string(field);
	switch (kind) {
		case PipelineFilterValueKind::String:
			predicate["equals"] = std::string(text);
			break;
		case PipelineFilterValueKind::Integer:
			predicate["equals"] = integer;
			break;
		case PipelineFilterValueKind::Boolean:
			predicate["equals"] = boolean;
			break;
	}
	return predicate;
}

bool has_option(const PipelineComponent& component, const char* key) {
	return component.plugin_config.is_object() &&
		component.plugin_config.contains(key);
}

// Components parsed from a configuration file carry their JSON; components
// assembled in code describe a single equality through the typed fields.
PipelineComponentRegistry::Instance filter_factory(
	const PipelineComponent& component, const Sink*) {
	if (has_option(component, "condition")) {
		return transform_instance<FilterTransform>(
			&filter_pipeline_record, component, component.plugin_config);
	}
	if (component.filter_field.empty()) {
		throw std::invalid_argument(fmt::format(
			"filter '{}' has no field predicate", component.id));
	}
	nlohmann::json config = nlohmann::json::object();
	config["condition"] = equality_predicate(component.filter_field,
		component.filter_kind, component.filter_equals,
		component.filter_integer, component.filter_boolean);
	return transform_instance<FilterTransform>(
		&filter_pipeline_record, component, config);
}

PipelineComponentRegistry::Instance route_factory(
	const PipelineComponent& component, const Sink*) {
	if (has_option(component, "route") || has_option(component, "routes")) {
		return transform_instance<RouteTransform>(
			&route_pipeline_record, component, component.plugin_config);
	}
	if (component.route_rules.empty()) {
		throw std::invalid_argument(fmt::format(
			"route '{}' has no route rules", component.id));
	}
	nlohmann::json config = nlohmann::json::object();
	for (const auto& rule : component.route_rules) {
		config["route"][std::string(std::string_view(rule.name))] =
			equality_predicate(
			rule.field, rule.kind, rule.equals, rule.integer, rule.boolean);
	}
	return transform_instance<RouteTransform>(
		&route_pipeline_record, component, config);
}

PipelineComponentRegistry::Instance remap_factory(
	const PipelineComponent& component, const Sink*) {
	return transform_instance<RemapTransform>(
		&remap_pipeline_record, component, component.plugin_config);
}

PipelineComponentRegistry::Instance sample_factory(
	const PipelineComponent& component, const Sink*) {
	return transform_instance<SampleTransform>(
		&sample_pipeline_record, component, component.plugin_config);
}

PipelineComponentRegistry::Instance throttle_factory(
	const PipelineComponent& component, const Sink*) {
	return transform_instance<ThrottleTransform>(
		&throttle_pipeline_record, component, component.plugin_config);
}

} // namespace

void registerBuiltinTransforms(PipelineComponentRegistry& registry) {
	registry.registerFactory("filter", &filter_factory);
	registry.registerFactory("route", &route_factory);
	registry.registerFactory("remap", &remap_factory);
	registry.registerFactory("sample", &sample_factory);
	registry.registerFactory("throttle", &throttle_factory);
}

PipelineRouter::PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
	seastar::sstring source_id,
	const InternalMetricsSource* metrics_source,
	const PipelineComponentRegistry& components,
	const PipelinePortRegistry& ports)
	: PipelineRouter(std::move(sinks), std::move(graph), std::move(source_id),
		metrics_source, components, ports, nullptr) {}

PipelineRouter::PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
	seastar::sstring source_id,
	const InternalMetricsSource* metrics_source,
	ComponentMetricsRegistry& shared_metrics,
	const PipelineComponentRegistry& components,
	const PipelinePortRegistry& ports)
	: PipelineRouter(std::move(sinks), std::move(graph), std::move(source_id),
		metrics_source, components, ports, &shared_metrics) {}

PipelineRouter::PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
	seastar::sstring source_id,
	const InternalMetricsSource* metrics_source,
	const PipelineComponentRegistry& components,
	const PipelinePortRegistry& ports,
	ComponentMetricsRegistry* shared_metrics)
	: _components(graph.components()), _source_id(std::move(source_id)),
	  _metrics(metrics_source),
	  _metrics_registry(shared_metrics ? shared_metrics : &_metrics), _plan() {
	for (const auto& component : _components) {
		_metrics_registry->registerComponent(component.id,
			component.id == _source_id, component.is_sink);
	}
	PipelinePortRegistry effective_ports = ports;
	for (const auto& component : _components) {
		for (const auto& [name, tag] : component.output_ports) {
			auto existing = effective_ports.tagFor(component.type, name);
			if (existing) {
				if (*existing != tag) {
					throw std::invalid_argument(fmt::format(
						"source '{}' port '{}' conflicts with its registered runtime tag",
						component.id, name));
				}
				continue;
			}
			effective_ports.registerPort(component.type, name, tag);
		}
	}

	for (size_t i = 0; i < _components.size(); ++i) {
		_component_by_id.emplace(_components[i].id, i);
		if (!components.hasType(_components[i].type)) {
			throw std::invalid_argument(fmt::format(
				"runtime pipeline component '{}' of type '{}' is not registered",
				_components[i].id, _components[i].type));
		}
	}

	if (_component_by_id.find(_source_id) == _component_by_id.end()) {
		throw std::invalid_argument(fmt::format(
			"runtime source '{}' is not present in the pipeline graph", _source_id));
	}

	std::function<bool(const seastar::sstring&,
		std::unordered_set<seastar::sstring>&)> is_reachable =
		[&](const seastar::sstring& component_id,
			std::unordered_set<seastar::sstring>& visiting) {
			if (component_id == _source_id) {
				return true;
			}
			if (!visiting.insert(component_id).second) {
				return false;
			}
			auto component_it = _component_by_id.find(component_id);
			if (component_it == _component_by_id.end()) {
				return false;
			}
			for (const auto& input : _components[component_it->second].inputs) {
				auto separator = input.find('.');
				auto upstream = separator == seastar::sstring::npos
					? input : seastar::sstring(input.data(), separator);
				if (is_reachable(upstream, visiting)) {
					return true;
				}
			}
			return false;
		};

	std::unordered_set<seastar::sstring> reachable_sinks;
	for (const auto& sink : sinks) {
		std::unordered_set<seastar::sstring> visiting;
		if (is_reachable(sink.id, visiting)) {
			reachable_sinks.insert(sink.id);
		}
	}

	for (const auto& component : _components) {
		const Sink* sink_config = nullptr;
		for (const auto& candidate : sinks) {
			if (candidate.id == component.id) {
				sink_config = &candidate;
				break;
			}
		}
		if (component.is_sink && sink_config &&
			!reachable_sinks.contains(component.id)) {
			continue;
		}
		auto instance = components.create(component, sink_config);
		if (!instance.process && !instance.pluginProcess) {
			throw std::invalid_argument(fmt::format(
				"runtime component '{}' factory returned no process function",
				component.id));
		}
		auto index = _instances.size();
		_instances.push_back(std::move(instance));
		_instance_by_id.emplace(component.id, index);
		_stage_by_id.emplace(component.id,
			_plan.addNode(_instances.back().process, _instances.back().state,
				_instances.back().pluginProcess,
				_metrics_registry->handle(component.id),
				component.is_sink));
		if (_instances.back().setMetrics) {
			_instances.back().setMetrics(_instances.back().state,
				_metrics_registry->handle(component.id));
		}
	}

	for (const auto& component : _components) {
		auto target_it = _stage_by_id.find(component.id);
		if (target_it == _stage_by_id.end()) {
			continue;
		}
		for (const auto& input : component.inputs) {
			auto separator = input.find('.');
			const bool has_port = separator != seastar::sstring::npos;
			auto upstream = has_port
				? seastar::sstring(input.data(), separator) : input;
			auto upstream_it = _stage_by_id.find(upstream);
			if (upstream_it == _stage_by_id.end()) {
				continue;
			}
			auto port = has_port
				? seastar::sstring(input.data() + separator + 1,
					input.size() - separator - 1)
				: seastar::sstring{};
			if (!port.empty()) {
				auto tag = effective_ports.tagFor(
					_components[_component_by_id.at(upstream)].type, port);
				if (!tag) {
					throw std::invalid_argument(fmt::format(
						"pipeline port '{}' has no runtime tag mapping", port));
				}
				_plan.connect(upstream_it->second, target_it->second, port);
				_plan.indexTaggedEdge(upstream_it->second, *tag);
			} else {
				_plan.connect(upstream_it->second, target_it->second);
			}
		}
	}

	for (const auto& component : _components) {
		auto stage_it = _stage_by_id.find(component.id);
		if (stage_it == _stage_by_id.end()) {
			continue;
		}
		std::unordered_map<std::string, PipelineOutputPort> outputs;
		outputs.emplace("", PipelineOutputPort(&_plan, stage_it->second, {}));
		for (const auto& [name, tag] : component.output_ports) {
			outputs.emplace(std::string(name),
				PipelineOutputPort(&_plan, stage_it->second, tag));
		}
		_plan.bindOutputs(stage_it->second, std::move(outputs));
		auto instance_it = _instance_by_id.find(component.id);
		if (instance_it != _instance_by_id.end()) {
			auto& instance = _instances[instance_it->second];
			if (instance.bindOutputs) {
				instance.bindOutputs(
					instance.state, _plan.context(stage_it->second));
			}
		}
	}
	_source_stage = _stage_by_id.at(_source_id);
	_has_source_stage = true;
}

PipelineRouter::PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
	seastar::sstring source_id,
	const PipelineComponentRegistry& components,
	const PipelinePortRegistry& ports)
	: PipelineRouter(std::move(sinks), std::move(graph), std::move(source_id),
		nullptr, components, ports) {}

const PipelineComponentRegistry& PipelineRouter::defaultComponents() {
	static const auto registry = [] {
		PipelineComponentRegistry value;
		value.registerFactory("clickhouse", &clickhouse_factory);
		registerBuiltinTransforms(value);
		value.registerType("otel", &forward_pipeline_record);
		value.registerType("opentelemetry", &forward_pipeline_record);
		value.registerType("forward", &forward_pipeline_record);
		value.registerType("TCP", &forward_pipeline_record);
		value.registerType("TLS", &forward_pipeline_record);
		value.registerType("UNIX", &forward_pipeline_record);
		return value;
	}();
	return registry;
}

const PipelinePortRegistry& PipelineRouter::defaultPorts() {
	static const auto registry = [] {
		PipelinePortRegistry value;
		value.registerPort("opentelemetry", "traces", "otel.trace");
		value.registerPort("opentelemetry", "metrics", "otel.metrics");
		value.registerPort("opentelemetry", "logs", "otel.log");
		value.registerPort("otel", "traces", "otel.trace");
		value.registerPort("otel", "metrics", "otel.metrics");
		value.registerPort("otel", "logs", "otel.log");
		return value;
	}();
	return registry;
}

seastar::future<> PipelineRouter::start() {
	for (auto& instance : _instances) {
		if (instance.start) {
			co_await instance.start(instance.state);
		}
	}
	co_return;
}

seastar::future<> PipelineRouter::stop() {
	for (auto it = _instances.rbegin(); it != _instances.rend(); ++it) {
		if (it->stop) {
			co_await it->stop(it->state);
		}
	}
	co_return;
}

void PipelineRouter::add(std::string_view tag, const StackLogFrame& frame) {
	if (_has_source_stage) {
		_plan.dispatch(_source_stage, tag, frame);
	}
}

bool PipelineRouter::isOverloaded() const {
	return std::any_of(_instances.begin(), _instances.end(),
		[](const auto& instance) {
			return instance.overloaded && instance.overloaded(instance.state);
		});
}

seastar::future<> PipelineRouter::waitForCapacity() {
	for (auto& instance : _instances) {
		if (instance.overloaded && instance.overloaded(instance.state)) {
			co_await instance.waitForCapacity(instance.state);
		}
	}
}

uint64_t PipelineRouter::rowsInserted() const {
	uint64_t rows = 0;
	for (const auto& instance : _instances) {
		if (instance.rowsInserted) {
			rows += instance.rowsInserted(instance.state);
		}
	}
	return rows;
}

uint64_t PipelineRouter::bufferedRows() const {
	uint64_t rows = 0;
	for (const auto& instance : _instances) {
		if (instance.bufferedRows) {
			rows += instance.bufferedRows(instance.state);
		}
	}
	return rows;
}

} // namespace RapidIngestor
