#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "nlohmann/json_fwd.hpp"

#include "rapid_ingestor_vrl.hh"

// Built-in transforms, modelled on Vector's `filter`, `route`, `remap`,
// `sample` and `throttle`. Each type is constructed from its JSON
// configuration (throwing std::invalid_argument when it is invalid) and holds
// the state of one instance on one shard.
namespace RapidIngestor {

using TransformPorts = std::vector<std::pair<std::string, std::string>>;

// Validates a built-in transform's configuration, compiling any VRL in it,
// and returns its named output ports as {port, runtime tag}. Types that are
// not built-in transforms are accepted and have no ports.
TransformPorts describeTransform(std::string_view type,
	const nlohmann::json& config);

struct FilterTransform {
	explicit FilterTransform(const nlohmann::json& config);

	bool matches(const StackLogFrame& frame) {
		arena.reset();
		return condition.check(frame, arena);
	}

	Vrl::Program condition;
	Vrl::Arena arena;
};

struct RouteTransform {
	static constexpr std::string_view UNMATCHED_PORT = "_unmatched";
	static constexpr std::string_view UNMATCHED_TAG = "route._unmatched";

	struct Route {
		std::string name;
		std::string tag;
		Vrl::Program condition;
	};

	explicit RouteTransform(const nlohmann::json& config);
	TransformPorts ports() const;

	std::vector<Route> routes;
	bool reroute_unmatched = true;
	Vrl::Arena arena;
};

struct RemapTransform {
	static constexpr std::string_view DROPPED_PORT = "dropped";
	static constexpr std::string_view DROPPED_TAG = "remap.dropped";

	explicit RemapTransform(const nlohmann::json& config);
	TransformPorts ports() const;

	Vrl::Program program;
	bool drop_on_error = false;
	bool drop_on_abort = true;
	bool reroute_dropped = false;
	Vrl::Arena arena;
};

class SampleTransform {
public:
	enum class Decision : uint8_t { Excluded, Sampled, Dropped };

	explicit SampleTransform(const nlohmann::json& config);

	Decision decide(const StackLogFrame& frame);

	// Whether sampled records get the sample-rate field (`sample_rate_key`).
	bool annotates() const noexcept { return !_rate_key.empty(); }
	// Sets the sample-rate field. The views written to `frame` stay valid for
	// the lifetime of this transform.
	void annotate(StackLogFrame& frame) const;

private:
	uint64_t _rate = 0;
	double _ratio = 0.0;
	uint64_t _hash_threshold = 0;
	uint64_t _counter = 0;
	double _accumulator = 0.0;
	std::string _key_field;
	std::string _rate_key = "sample_rate";
	std::string _rate_label;
	Vrl::Program _exclude;
	Vrl::Arena _arena;
};

class ThrottleTransform {
public:
	explicit ThrottleTransform(const nlohmann::json& config);

	// `now_ns` is a monotonic clock reading.
	bool admit(const StackLogFrame& frame, uint64_t now_ns);

	size_t trackedKeys() const noexcept { return _buckets.size(); }

private:
	static constexpr size_t MAX_KEY_PARTS = 16;

	struct KeyPart {
		std::string text;
		bool is_field = false;
	};
	struct KeyHash {
		using is_transparent = void;
		size_t operator()(std::string_view value) const noexcept {
			return std::hash<std::string_view>{}(value);
		}
	};

	bool renderKey(const StackLogFrame& frame, std::string_view& key);
	void sweep(uint64_t now_ns);

	// GCRA: `_interval_ns` is the time one record costs, `_capacity_ns` the
	// time a full burst of `threshold` records costs. Each bucket stores the
	// instant at which it will have fully refilled.
	uint64_t _interval_ns = 1;
	uint64_t _capacity_ns = 1;
	uint64_t _shared = 0;
	uint64_t _last_sweep = 0;
	std::vector<KeyPart> _key_parts;
	bool _keyed = false;
	std::unordered_map<std::string, uint64_t, KeyHash, std::equal_to<>> _buckets;
	Vrl::Program _exclude;
	Vrl::Arena _arena;
};

} // namespace RapidIngestor
