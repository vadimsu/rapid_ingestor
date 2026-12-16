#pragma once

#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

#include <seastar/core/metrics.hh>
#include <seastar/core/seastar.hh>

#include "rapid_ingestor_clickhouse_sink.hh"
#include "rapid_ingestor_config.hh"
#include "rapid_ingestor_record.hh"

namespace RapidIngestor {

class PipelineExecutionPlan;
class PipelineOutputPort;
class PluginContext;

struct ComponentMetricsHandle {
		uint64_t dispatched = 0;
		uint64_t sink_records = 0;
		uint64_t records_received = 0;
		uint64_t messages_received = 0;
		uint64_t bytes_received = 0;
		uint64_t parse_failures = 0;
		uint64_t disconnects = 0;
		uint64_t unparsed_bytes = 0;
		int64_t active_connections = 0;
		uint64_t records_matched = 0;
		uint64_t records_dropped = 0;
		uint64_t records_emitted = 0;
		uint64_t rows_inserted = 0;
		uint64_t flushes = 0;
		uint64_t flush_failures = 0;
		uint64_t retries = 0;
		uint64_t insert_latency_ns = 0;
		uint64_t record_encode_sample_ns = 0;
		uint64_t record_encode_samples = 0;
		uint64_t wire_build_ns = 0;
		uint64_t wire_batch_rows = 0;
		uint64_t wire_batch_bytes = 0;
		uint64_t backpressure_ns = 0;
		uint64_t pending_rows = 0;
		int64_t connection_state = 0;
		int64_t backpressure_state = 0;
		bool is_source = false;
		bool is_sink = false;
};

class ComponentMetricsRegistry {
public:
	using MetricsHandle = ComponentMetricsHandle;

	ComponentMetricsRegistry() = default;
	explicit ComponentMetricsRegistry(const InternalMetricsSource* source) {
		configure(source);
	}
	void configure(const InternalMetricsSource* source);
	void registerComponent(std::string_view component, bool is_source,
		bool is_sink);
	MetricsHandle* handle(std::string_view component);

private:
	struct Entry {
		MetricsHandle counters;
		seastar::metrics::metric_groups metrics;
	};
	std::unordered_map<std::string, std::unique_ptr<Entry>> _entries;
	std::vector<std::string> _include;
	std::vector<std::string> _exclude;
	bool _configured = false;

	bool enabled(std::string_view component) const;
};

struct PluginCapabilities {
	bool acceptsRecords = false;
	bool emitsRecords = false;
	bool supportsBackpressure = false;
	bool supportsRetainedRecords = false;
	bool supportsMaterializedRecords = true;
	bool supportsCrossCore = false;
	bool supportsFanout = false;
};

struct CoreCapabilities {
	uint32_t pluginApiVersion = 1;
	bool supportsRetainedRecords = true;
	bool supportsMaterializedRecords = true;
	bool supportsCrossCore = false;
};

struct PluginInfo {
	seastar::sstring type;
	seastar::sstring name;
	seastar::sstring apiVersion = "1";
	PluginCapabilities capabilities;
	CoreCapabilities core;
};

using PluginInitFn = bool (*)(PluginInfo&);
using PipelineProcessFn = void (*)(PipelineExecutionPlan&, size_t, void*,
	std::string_view, const StackLogFrame&);
using PluginProcessFn = void (*)(
	void*, const InternalRecordView&, const PluginContext&);
using PluginBindFn = void (*)(void*, const PluginContext&);

struct PipelineStringFilter {
	std::string field;
	std::string expected;
	int64_t expected_integer = 0;
	bool expected_boolean = false;
	PipelineFilterValueKind kind = PipelineFilterValueKind::String;

	bool matches(const StackLogFrame& frame) const {
		auto value = frame.find(field);
		if (!value) {
			return false;
		}
		switch (kind) {
			case PipelineFilterValueKind::String:
				return value->type == MsgPackType::String && value->val == expected;
			case PipelineFilterValueKind::Integer:
				return value->type == MsgPackType::Integer &&
					value->as_int() == expected_integer;
			case PipelineFilterValueKind::Boolean:
				return value->type == MsgPackType::Boolean &&
					!value->val.empty() && (value->val[0] != 0) == expected_boolean;
		}
		return false;
	}
};

struct PipelineRoute {
	std::vector<PipelineRouteRule> rules;

	bool matches(const PipelineRouteRule& rule,
		const StackLogFrame& frame) const {
		auto value = frame.find(rule.field);
		if (!value) {
			return false;
		}
		switch (rule.kind) {
			case PipelineFilterValueKind::String:
				return value->type == MsgPackType::String && value->val == rule.equals;
			case PipelineFilterValueKind::Integer:
				return value->type == MsgPackType::Integer &&
					value->as_int() == rule.integer;
			case PipelineFilterValueKind::Boolean:
				return value->type == MsgPackType::Boolean &&
					!value->val.empty() && (value->val[0] != 0) == rule.boolean;
		}
		return false;
	}
};

class PipelineComponentRegistry {
public:
	struct Instance {
		PipelineProcessFn process = nullptr;
		void* state = nullptr;
		std::shared_ptr<void> owner;
		using StartFn = seastar::future<> (*)(void*);
		using OverloadedFn = bool (*)(const void*);
		using WaitFn = seastar::future<> (*)(void*);
		using RowsFn = uint64_t (*)(const void*);
		using BufferedRowsFn = uint64_t (*)(const void*);
		using StopFn = seastar::future<> (*)(void*);
		using SetMetricsFn = void (*)(void*, ComponentMetricsHandle*);
		StartFn start = nullptr;
		OverloadedFn overloaded = nullptr;
		WaitFn waitForCapacity = nullptr;
		RowsFn rowsInserted = nullptr;
		PluginProcessFn pluginProcess = nullptr;
		PluginBindFn bindOutputs = nullptr;
		BufferedRowsFn bufferedRows = nullptr;
		StopFn stop = nullptr;
		SetMetricsFn setMetrics = nullptr;
	};
	using FactoryFn = Instance (*)(const PipelineComponent&, const Sink*);
	using PluginFactoryFn = Instance (*)(const nlohmann::json&);

	void registerType(seastar::sstring type, PipelineProcessFn process);
	void registerFactory(seastar::sstring type, FactoryFn factory);
	void registerPlugin(seastar::sstring type, PluginInitFn init,
		PluginFactoryFn factory);
	PipelineProcessFn processFor(std::string_view type) const;
	bool hasType(std::string_view type) const;
	const PluginInfo* pluginInfo(std::string_view type) const;
	Instance create(const PipelineComponent& component,
		const Sink* config) const;

private:
	std::unordered_map<seastar::sstring, PipelineProcessFn> _factories;
	std::unordered_map<seastar::sstring, FactoryFn> _component_factories;
	std::unordered_map<seastar::sstring, PluginFactoryFn> _plugin_factories;
	std::unordered_map<seastar::sstring, PluginInfo> _plugins;
};

class PipelinePortRegistry {
public:
	void registerPort(seastar::sstring component_type,
		seastar::sstring name, seastar::sstring tag);
	void registerPort(seastar::sstring name, seastar::sstring tag);
	std::optional<seastar::sstring> tagFor(
		std::string_view component_type, std::string_view name) const;

private:
	std::unordered_map<seastar::sstring, seastar::sstring> _tags;
};

struct PipelineStringHash {
	using is_transparent = void;
	size_t operator()(std::string_view value) const noexcept {
		return std::hash<std::string_view>{}(value);
	}
	size_t operator()(const std::string& value) const noexcept {
		return operator()(std::string_view(value));
	}
	size_t operator()(const seastar::sstring& value) const noexcept {
		return operator()(std::string_view(value));
	}
};

struct PipelineStringEqual {
	using is_transparent = void;
	bool operator()(std::string_view left, std::string_view right) const noexcept {
		return left == right;
	}
};

struct CompiledPipelineEdge {
	size_t target = 0;
	seastar::sstring port;
};

class PipelineOutputPort {
public:
	PipelineOutputPort() = default;
	void emit(const InternalRecordView& record) const;
	bool valid() const noexcept { return _plan != nullptr; }

private:
	friend class PipelineExecutionPlan;
	friend class PipelineRouter;
	PipelineOutputPort(PipelineExecutionPlan* plan, size_t source,
		seastar::sstring tag)
		: _plan(plan), _source(source), _tag(std::move(tag)) {}

	PipelineExecutionPlan* _plan = nullptr;
	size_t _source = 0;
	seastar::sstring _tag;
};

class PluginContext {
public:
	const PipelineOutputPort& output() const;
	const PipelineOutputPort& output(std::string_view name) const;

private:
	friend class PipelineExecutionPlan;
	void setOutputs(std::unordered_map<std::string, PipelineOutputPort> outputs) {
		_outputs = std::move(outputs);
	}

	std::unordered_map<std::string, PipelineOutputPort> _outputs;
};

class PipelineExecutionPlan {
public:
	using ProcessFn = PipelineProcessFn;

	struct Node {
		ProcessFn process = nullptr;
		void* state = nullptr;
		PluginProcessFn plugin_process = nullptr;
		PluginContext plugin_context;
		std::vector<CompiledPipelineEdge> outputs;
		std::unordered_map<std::string, std::vector<size_t>,
			PipelineStringHash, PipelineStringEqual> outputs_by_tag;
		std::vector<size_t> untagged_outputs;
		ComponentMetricsRegistry::MetricsHandle* metrics = nullptr;
		bool metric_sink = false;
	};

	size_t addNode(ProcessFn process, void* state,
		PluginProcessFn plugin_process = nullptr,
		ComponentMetricsRegistry::MetricsHandle* metrics = nullptr,
		bool metric_sink = false) {
		_nodes.push_back({process, state, plugin_process, {}, {}, {}, {},
			metrics, metric_sink});
		return _nodes.size() - 1;
	}

	void connect(size_t source, size_t target, seastar::sstring port = {}) {
		auto& node = _nodes[source];
		const auto edge_index = node.outputs.size();
		node.outputs.push_back({target, std::move(port)});
		if (node.outputs.back().port.empty()) {
			node.untagged_outputs.push_back(edge_index);
		}
	}

	void dispatch(size_t node, std::string_view tag,
		const StackLogFrame& frame) {
		auto& current = _nodes[node];
		if (current.metrics) {
			++current.metrics->dispatched;
			if (!current.metrics->is_source && !current.metrics->is_sink) {
				++current.metrics->records_received;
			}
			if (current.metric_sink) {
				++current.metrics->sink_records;
			}
		}
		if (current.plugin_process) {
			InternalRecordView record{
				.signal = TelemetrySignal::Logs,
				.tag = tag,
				.fields = frame};
			current.plugin_process(
				current.state, record, current.plugin_context);
		} else {
			current.process(*this, node, current.state, tag, frame);
		}
	}

	void emit(size_t source, std::string_view tag,
		const StackLogFrame& frame) {
		auto& node = _nodes[source];
		for (auto edge_index : node.untagged_outputs) {
			if (node.metrics) ++node.metrics->records_emitted;
			dispatch(node.outputs[edge_index].target, tag, frame);
		}
		auto tagged = node.outputs_by_tag.find(tag);
		if (tagged != node.outputs_by_tag.end()) {
			for (auto edge_index : tagged->second) {
				if (node.metrics) ++node.metrics->records_emitted;
				dispatch(node.outputs[edge_index].target, tag, frame);
			}
		}
	}

	void indexTaggedEdge(size_t source, std::string tag) {
		auto& node = _nodes[source];
		node.outputs_by_tag[std::move(tag)].push_back(
			node.outputs.size() - 1);
	}

	void bindOutputs(size_t source,
		std::unordered_map<std::string, PipelineOutputPort> outputs);
	const PluginContext& context(size_t node) const {
		return _nodes[node].plugin_context;
	}
	ComponentMetricsRegistry::MetricsHandle* metrics(size_t node) {
		return _nodes[node].metrics;
	}
private:
	std::vector<Node> _nodes;
};

class PipelineRouter {
public:
	PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
		seastar::sstring source_id,
		const InternalMetricsSource* metrics_source = nullptr,
		const PipelineComponentRegistry& components = defaultComponents(),
		const PipelinePortRegistry& ports = defaultPorts());
	PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
		seastar::sstring source_id,
		const InternalMetricsSource* metrics_source,
		ComponentMetricsRegistry& shared_metrics,
		const PipelineComponentRegistry& components = defaultComponents(),
		const PipelinePortRegistry& ports = defaultPorts());
	PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
		seastar::sstring source_id,
		const PipelineComponentRegistry& components,
		const PipelinePortRegistry& ports);

	seastar::future<> start();
	seastar::future<> stop();
	void add(std::string_view tag, const StackLogFrame& frame);
	bool isOverloaded() const;
	seastar::future<> waitForCapacity();
	uint64_t rowsInserted() const;
	uint64_t bufferedRows() const;

private:
	std::vector<PipelineComponentRegistry::Instance> _instances;
	std::unordered_map<seastar::sstring, size_t> _component_by_id;
	std::unordered_map<seastar::sstring, size_t> _instance_by_id;
	std::unordered_map<seastar::sstring, size_t> _stage_by_id;
	std::vector<PipelineComponent> _components;
	ComponentMetricsRegistry _metrics;
	ComponentMetricsRegistry* _metrics_registry;
	PipelineExecutionPlan _plan;
	seastar::sstring _source_id;
	size_t _source_stage = 0;
	bool _has_source_stage = false;

	PipelineRouter(std::vector<Sink> sinks, PipelineGraph graph,
		seastar::sstring source_id,
		const InternalMetricsSource* metrics_source,
		const PipelineComponentRegistry& components,
		const PipelinePortRegistry& ports,
		ComponentMetricsRegistry* shared_metrics);
	static const PipelineComponentRegistry& defaultComponents();
	static const PipelinePortRegistry& defaultPorts();
};

} // namespace RapidIngestor
