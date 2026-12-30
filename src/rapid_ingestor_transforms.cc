#include "rapid_ingestor_transforms.hh"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <stdexcept>

#include <fmt/format.h>

#include "nlohmann/json.hpp"

namespace RapidIngestor {

namespace {

void requireObject(const nlohmann::json& config, std::string_view type) {
	if (!config.is_object()) {
		throw std::invalid_argument(fmt::format(
			"{} configuration must be an object", type));
	}
}

// Rejects options this implementation does not act on, so that a
// misspelled or unsupported option cannot silently change what a transform
// does with records.
void checkOptions(const nlohmann::json& config,
	std::initializer_list<std::string_view> supported,
	std::initializer_list<std::string_view> unsupported) {
	for (const auto& [key, value] : config.items()) {
		if (key == "type" || key == "inputs" ||
			std::find(supported.begin(), supported.end(), key) !=
				supported.end()) {
			continue;
		}
		if (std::find(unsupported.begin(), unsupported.end(), key) !=
			unsupported.end()) {
			throw std::invalid_argument(fmt::format(
				"option '{}' is not supported", key));
		}
		throw std::invalid_argument(fmt::format("unknown option '{}'", key));
	}
}

bool boolOption(const nlohmann::json& config, const char* key, bool fallback) {
	auto it = config.find(key);
	if (it == config.end()) {
		return fallback;
	}
	if (!it->is_boolean()) {
		throw std::invalid_argument(fmt::format("{} must be a boolean", key));
	}
	return it->get<bool>();
}

std::string stringOption(const nlohmann::json& config, const char* key,
	std::string fallback) {
	auto it = config.find(key);
	if (it == config.end()) {
		return fallback;
	}
	if (!it->is_string()) {
		throw std::invalid_argument(fmt::format("{} must be a string", key));
	}
	return it->get<std::string>();
}

bool positiveInteger(const nlohmann::json& value, uint64_t& out) {
	if (value.is_number_unsigned()) {
		out = value.get<uint64_t>();
	} else if (value.is_number_integer() && value.get<int64_t>() > 0) {
		out = static_cast<uint64_t>(value.get<int64_t>());
	} else {
		return false;
	}
	return out != 0;
}

Vrl::Program compileAt(std::string_view path, const nlohmann::json& condition) {
	try {
		return Vrl::Program::conditionFromJson(condition);
	} catch (const std::exception& error) {
		throw std::invalid_argument(fmt::format("{}: {}", path, error.what()));
	}
}

Vrl::Program excludeOption(const nlohmann::json& config) {
	auto it = config.find("exclude");
	return it == config.end() ? Vrl::Program() : compileAt("exclude", *it);
}

// The text Vector hashes or groups by: strings as they are, other scalars in
// their canonical form, so one value keys identically however it is encoded.
std::string_view fieldText(const MsgPackElement& element, Vrl::Arena& arena) {
	switch (element.type) {
		case MsgPackType::Integer: {
			if (element.val.empty()) {
				return "0";
			}
			char buffer[24];
			auto [end, error] = std::to_chars(
				buffer, buffer + sizeof(buffer), element.as_int());
			return arena.store(std::string_view(
				buffer, static_cast<size_t>(end - buffer)));
		}
		case MsgPackType::Boolean:
			return !element.val.empty() && element.val[0] != 0
				? "true" : "false";
		case MsgPackType::Float:
			return arena.store(Vrl::formatFloat(element.as_float()));
		default:
			return element.val;
	}
}

// FNV-1a with a finalizer. Fixed rather than std::hash so that every shard
// and every instance makes the same decision for a given key.
uint64_t hashBytes(std::string_view bytes) noexcept {
	uint64_t hash = 0xcbf29ce484222325ull;
	for (unsigned char c : bytes) {
		hash ^= c;
		hash *= 0x100000001b3ull;
	}
	hash ^= hash >> 33;
	hash *= 0xff51afd7ed558ccdull;
	hash ^= hash >> 33;
	hash *= 0xc4ceb9fe1a85ec53ull;
	hash ^= hash >> 33;
	return hash;
}

} // namespace

TransformPorts describeTransform(std::string_view type,
	const nlohmann::json& config) {
	if (type == "filter") {
		FilterTransform validated(config);
		return {};
	}
	if (type == "route") {
		return RouteTransform(config).ports();
	}
	if (type == "remap") {
		return RemapTransform(config).ports();
	}
	if (type == "sample") {
		SampleTransform validated(config);
		return {};
	}
	if (type == "throttle") {
		ThrottleTransform validated(config);
		return {};
	}
	return {};
}

FilterTransform::FilterTransform(const nlohmann::json& config) {
	requireObject(config, "filter");
	auto it = config.find("condition");
	if (it == config.end()) {
		throw std::invalid_argument("filter requires a condition");
	}
	condition = compileAt("condition", *it);
}

RouteTransform::RouteTransform(const nlohmann::json& config) {
	requireObject(config, "route");
	auto vector_form = config.find("route");
	auto legacy_form = config.find("routes");
	if (vector_form != config.end() && legacy_form != config.end()) {
		throw std::invalid_argument("use either 'route' or 'routes', not both");
	}
	const auto& table = vector_form != config.end() ? vector_form : legacy_form;
	if (table == config.end() || !table->is_object() || table->empty()) {
		throw std::invalid_argument(
			"route requires a non-empty 'route' object");
	}
	for (const auto& [name, value] : table->items()) {
		if (name.empty()) {
			throw std::invalid_argument("route names must not be empty");
		}
		if (name == UNMATCHED_PORT || name == "_default") {
			throw std::invalid_argument(fmt::format(
				"route name '{}' is reserved", name));
		}
		const bool wrapped = value.is_object() && value.contains("condition");
		routes.push_back({name, fmt::format("route.{}", name), compileAt(
			fmt::format("route.{}", name),
			wrapped ? value["condition"] : value)});
	}
	reroute_unmatched = boolOption(config, "reroute_unmatched", true);
}

TransformPorts RouteTransform::ports() const {
	TransformPorts result;
	for (const auto& route : routes) {
		result.emplace_back(route.name, route.tag);
	}
	if (reroute_unmatched) {
		result.emplace_back(UNMATCHED_PORT, UNMATCHED_TAG);
	}
	return result;
}

RemapTransform::RemapTransform(const nlohmann::json& config) {
	requireObject(config, "remap");
	checkOptions(config,
		{"source", "drop_on_error", "drop_on_abort", "reroute_dropped"},
		{"file", "timezone", "metric_tag_values", "runtime"});
	auto source = config.find("source");
	if (source == config.end() || !source->is_string()) {
		throw std::invalid_argument("remap requires a string 'source'");
	}
	try {
		program = Vrl::Program::compile(
			std::string_view(source->get_ref<const std::string&>()));
	} catch (const std::exception& error) {
		throw std::invalid_argument(fmt::format("source: {}", error.what()));
	}
	drop_on_error = boolOption(config, "drop_on_error", false);
	drop_on_abort = boolOption(config, "drop_on_abort", true);
	reroute_dropped = boolOption(config, "reroute_dropped", false);
}

TransformPorts RemapTransform::ports() const {
	TransformPorts result;
	if (reroute_dropped) {
		result.emplace_back(DROPPED_PORT, DROPPED_TAG);
	}
	return result;
}

SampleTransform::SampleTransform(const nlohmann::json& config) {
	requireObject(config, "sample");
	checkOptions(config,
		{"rate", "ratio", "key_field", "sample_rate_key", "exclude"},
		{"ratio_field", "rate_field", "group_by", "max_state_bytes",
			"internal_metrics"});
	auto rate = config.find("rate");
	auto ratio = config.find("ratio");
	if ((rate == config.end()) == (ratio == config.end())) {
		throw std::invalid_argument(
			"exactly one of 'rate' or 'ratio' must be provided");
	}
	if (rate != config.end()) {
		if (!positiveInteger(*rate, _rate)) {
			throw std::invalid_argument("rate must be a positive integer");
		}
		_rate_label = std::to_string(_rate);
	} else {
		if (!ratio->is_number()) {
			throw std::invalid_argument("ratio must be a number");
		}
		_ratio = ratio->get<double>();
		if (!(_ratio > 0.0 && _ratio <= 1.0)) {
			throw std::invalid_argument(
				"ratio must be greater than 0 and at most 1");
		}
		_hash_threshold = _ratio >= 1.0
			? std::numeric_limits<uint64_t>::max()
			: static_cast<uint64_t>(_ratio * 18446744073709551616.0);
		_rate_label = Vrl::formatFloat(_ratio);
	}
	_key_field = stringOption(config, "key_field", {});
	_rate_key = stringOption(config, "sample_rate_key", "sample_rate");
	_exclude = excludeOption(config);
}

SampleTransform::Decision SampleTransform::decide(const StackLogFrame& frame) {
	_arena.reset();
	if (_exclude && _exclude.check(frame, _arena)) {
		return Decision::Excluded;
	}
	const bool by_ratio = _rate == 0;
	bool sampled;
	if (by_ratio) {
		_accumulator += _ratio;
		sampled = _accumulator >= 1.0;
		if (sampled) {
			_accumulator -= 1.0;
		}
	} else {
		sampled = _counter % _rate == 0;
		++_counter;
	}
	if (!_key_field.empty()) {
		for (size_t i = 0; i < frame.count; ++i) {
			if (frame.elements[i].key != _key_field) {
				continue;
			}
			const uint64_t hash =
				hashBytes(fieldText(frame.elements[i], _arena));
			sampled = by_ratio ? hash <= _hash_threshold : hash % _rate == 0;
			break;
		}
	}
	return sampled ? Decision::Sampled : Decision::Dropped;
}

void SampleTransform::annotate(StackLogFrame& frame) const {
	const MsgPackElement element{MsgPackType::String, _rate_key, _rate_label};
	for (size_t i = 0; i < frame.count; ++i) {
		if (frame.elements[i].key == _rate_key) {
			frame.elements[i] = element;
			return;
		}
	}
	if (frame.count < MAX_FIELDS_PER_LOG) {
		frame.elements[frame.count++] = element;
	}
}

ThrottleTransform::ThrottleTransform(const nlohmann::json& config) {
	requireObject(config, "throttle");
	checkOptions(config, {"threshold", "window_secs", "key_field", "exclude"},
		{"internal_metrics"});
	auto threshold = config.find("threshold");
	uint64_t count = 0;
	if (threshold == config.end() || !positiveInteger(*threshold, count) ||
		count > std::numeric_limits<uint32_t>::max()) {
		throw std::invalid_argument("threshold must be a positive integer");
	}
	auto window = config.find("window_secs");
	if (window == config.end() || !window->is_number()) {
		throw std::invalid_argument("throttle requires a numeric window_secs");
	}
	// One year: keeps the nanosecond arithmetic far from overflow.
	constexpr double max_window_secs = 31536000.0;
	const double window_secs = window->get<double>();
	if (!(window_secs > 0.0 && window_secs <= max_window_secs)) {
		throw std::invalid_argument(fmt::format(
			"window_secs must be greater than 0 and at most {}",
			static_cast<uint64_t>(max_window_secs)));
	}
	const auto window_ns = static_cast<uint64_t>(std::llround(window_secs * 1e9));
	_interval_ns = std::max<uint64_t>(1, window_ns / count);
	_capacity_ns = _interval_ns * count;

	// `key_field` is a template, as in Vector: `{{ field }}` is replaced by
	// the field's value and any other text is literal.
	const std::string key_template = stringOption(config, "key_field", {});
	size_t pos = 0;
	while (pos < key_template.size()) {
		const size_t open = key_template.find("{{", pos);
		if (open != pos) {
			_key_parts.push_back({key_template.substr(pos, open - pos), false});
		}
		if (open == std::string::npos) {
			break;
		}
		const size_t close = key_template.find("}}", open + 2);
		if (close == std::string::npos) {
			throw std::invalid_argument(
				"key_field has an unterminated '{{' template");
		}
		std::string_view name(
			key_template.data() + open + 2, close - open - 2);
		while (!name.empty() && name.front() == ' ') {
			name.remove_prefix(1);
		}
		while (!name.empty() && name.back() == ' ') {
			name.remove_suffix(1);
		}
		if (name.empty()) {
			throw std::invalid_argument(
				"key_field has an empty '{{ }}' template");
		}
		_key_parts.push_back({std::string(name), true});
		_keyed = true;
		pos = close + 2;
	}
	if (_key_parts.size() > MAX_KEY_PARTS) {
		throw std::invalid_argument(fmt::format(
			"key_field may have at most {} parts", MAX_KEY_PARTS));
	}
	_exclude = excludeOption(config);
}

// False when a referenced field is missing; such records share one bucket.
bool ThrottleTransform::renderKey(const StackLogFrame& frame,
	std::string_view& key) {
	std::array<std::string_view, MAX_KEY_PARTS> pieces;
	size_t total = 0;
	for (size_t i = 0; i < _key_parts.size(); ++i) {
		const KeyPart& part = _key_parts[i];
		pieces[i] = part.text;
		if (part.is_field) {
			const MsgPackElement* element = nullptr;
			for (size_t j = 0; j < frame.count; ++j) {
				if (frame.elements[j].key == part.text) {
					element = &frame.elements[j];
					break;
				}
			}
			if (!element) {
				return false;
			}
			pieces[i] = fieldText(*element, _arena);
		}
		total += pieces[i].size();
	}
	if (_key_parts.size() == 1) {
		key = pieces[0];
		return true;
	}
	char* joined = _arena.allocate(total);
	size_t offset = 0;
	for (size_t i = 0; i < _key_parts.size(); ++i) {
		std::memcpy(joined + offset, pieces[i].data(), pieces[i].size());
		offset += pieces[i].size();
	}
	key = std::string_view(joined, total);
	return true;
}

// A bucket whose refill instant has passed is indistinguishable from a new
// one, so dropping it bounds the map to keys seen within one window.
void ThrottleTransform::sweep(uint64_t now_ns) {
	std::erase_if(_buckets, [now_ns](const auto& bucket) {
		return bucket.second <= now_ns;
	});
	_last_sweep = now_ns;
}

bool ThrottleTransform::admit(const StackLogFrame& frame, uint64_t now_ns) {
	_arena.reset();
	if (_exclude && _exclude.check(frame, _arena)) {
		return true;
	}
	uint64_t* refilled_at = &_shared;
	std::string_view key;
	if (_keyed && renderKey(frame, key)) {
		if (now_ns >= _last_sweep && now_ns - _last_sweep >= _capacity_ns) {
			sweep(now_ns);
		}
		auto it = _buckets.find(key);
		if (it == _buckets.end()) {
			it = _buckets.emplace(std::string(key), 0).first;
		}
		refilled_at = &it->second;
	}
	const uint64_t base = std::max(*refilled_at, now_ns);
	if (base - now_ns + _interval_ns > _capacity_ns) {
		return false;
	}
	*refilled_at = base + _interval_ns;
	return true;
}

} // namespace RapidIngestor
