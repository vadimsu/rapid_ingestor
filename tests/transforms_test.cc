#include <cstring>
#include <deque>
#include <iostream>
#include <string>

#include "nlohmann/json.hpp"
#include "src/rapid_ingestor_transforms.hh"

namespace {

using namespace RapidIngestor;
using nlohmann::json;

int failures = 0;

#define CHECK(expression) \
	do { \
		if (!(expression)) { \
			std::cerr << "FAILED line " << __LINE__ << ": " #expression "\n"; \
			++failures; \
		} \
	} while (0)

// A record whose values live outside the frame, like parser output.
struct Record {
	StackLogFrame frame;
	std::deque<std::string> storage;

	Record& add(MsgPackType type, std::string_view key, std::string value) {
		storage.push_back(std::move(value));
		frame.elements[frame.count++] = {type, key, storage.back()};
		return *this;
	}
	Record& text(std::string_view key, std::string_view value) {
		return add(MsgPackType::String, key, std::string(value));
	}
	Record& integer(std::string_view key, int32_t value) {
		std::string wire(4, '\0');
		for (int i = 0; i < 4; ++i) {
			wire[i] = static_cast<char>((value >> (24 - 8 * i)) & 0xff);
		}
		return add(MsgPackType::Integer, key, std::move(wire));
	}
	Record& boolean(std::string_view key, bool value) {
		return add(MsgPackType::Boolean, key, std::string(1, value ? 1 : 0));
	}
	Record& map(std::string_view key, std::string msgpack) {
		return add(MsgPackType::Map, key, std::move(msgpack));
	}
};

Record sample_record() {
	Record record;
	record.text("status", "ok")
		.integer("attempts", 4)
		.text("service.name", "api")
		.text("attempts_text", "17")
		.text("message", "Upstream ERROR seen")
		.boolean("enabled", true)
		// {"ns": "prod"}
		.map("kubernetes", std::string("\x81\xa2ns\xa4prod"));
	return record;
}

bool holds(std::string_view source, const StackLogFrame& frame) {
	Vrl::Arena arena;
	return Vrl::Program::compileCondition(source).check(frame, arena);
}

bool holds_json(const json& condition, const StackLogFrame& frame) {
	Vrl::Arena arena;
	return Vrl::Program::conditionFromJson(condition).check(frame, arena);
}

template <typename Build>
bool rejects(Build build) {
	try {
		build();
	} catch (const std::invalid_argument&) {
		return true;
	}
	return false;
}

template <typename Transform>
bool invalid(const json& config) {
	return rejects([&] { Transform transform(config); });
}

bool rejects_condition(std::string_view source) {
	return rejects([&] { Vrl::Program::compileCondition(source); });
}

const MsgPackElement* field(const StackLogFrame& frame, std::string_view key) {
	for (size_t i = 0; i < frame.count; ++i) {
		if (frame.elements[i].key == key) {
			return &frame.elements[i];
		}
	}
	return nullptr;
}

bool is_text(const StackLogFrame& frame, std::string_view key,
	std::string_view expected) {
	auto* element = field(frame, key);
	return element && element->type == MsgPackType::String &&
		element->val == expected;
}

bool is_integer(const StackLogFrame& frame, std::string_view key,
	int64_t expected) {
	auto* element = field(frame, key);
	return element && element->type == MsgPackType::Integer &&
		element->as_int() == expected;
}

Vrl::Outcome remap(std::string_view source, StackLogFrame& frame,
	Vrl::Arena& arena) {
	return Vrl::Program::compile(source).run(frame, arena);
}

void test_conditions() {
	auto record = sample_record();
	const auto& frame = record.frame;

	CHECK(holds(R"(.status != "error")", frame));
	CHECK(!holds(R"(.status != "ok")", frame));
	// A missing field reads as null, so it is unequal to any string.
	CHECK(holds(R"(.missing != "error")", frame));
	CHECK(holds(".missing == null", frame));
	CHECK(!holds(".status == null", frame));
	CHECK(holds(R"("ok" == .status)", frame));
	CHECK(!holds(R"(.kubernetes == "prod")", frame));

	CHECK(holds(".attempts > 3", frame));
	CHECK(!holds(".attempts > 4", frame));
	CHECK(holds(".attempts >= 4 && .attempts <= 4", frame));
	CHECK(holds(".attempts < 4.5", frame));
	CHECK(holds(".attempts == 4.0", frame));
	CHECK(holds(R"(.status < "pending")", frame));

	// Ordering values of different types is a runtime error: the condition
	// is false unless the error is handled.
	CHECK(!holds(".status > 3", frame));
	CHECK(holds(".status > 3 ?? true", frame));
	CHECK(holds("to_int!(.attempts_text) == 17", frame));

	CHECK(holds(".enabled", frame));
	CHECK(holds(".enabled == true && .enabled != false", frame));
	// A non-boolean result is not a match.
	CHECK(!holds(".status", frame));

	CHECK(holds("exists(.attempts)", frame));
	CHECK(holds("!exists(.missing)", frame));
	CHECK(holds(R"(."service.name" == "api")", frame));
	CHECK(holds(R"(.kubernetes.ns == "prod")", frame));
	CHECK(!holds("exists(.kubernetes.missing)", frame));

	CHECK(holds(R"(.status == "error" || .attempts > 3)", frame));
	// `&&` and `||` share a precedence level in VRL and associate left.
	CHECK(!holds("true || false && false", frame));
	CHECK(holds("true || (false && false)", frame));

	CHECK(holds(R"(contains(.message, "error", case_sensitive: false))", frame));
	CHECK(!holds(R"(contains(.message, "error"))", frame));
	CHECK(holds(R"(starts_with(downcase(.message), "upstream"))", frame));
	CHECK(holds("is_string(.status) && is_integer(.attempts)", frame));
	CHECK(holds("# comment\n.attempts ==\n\t4", frame));

	CHECK(rejects_condition(".status = \"x\""));
	CHECK(rejects_condition("del(.status)"));
	CHECK(rejects_condition("\"text\""));
	CHECK(rejects_condition(".status =="));
	CHECK(rejects_condition("unknown_function(.status)"));
	CHECK(rejects_condition(".items[0] == 1"));
	CHECK(rejects_condition("contains(.message)"));
}

void test_declarative_conditions() {
	auto record = sample_record();
	const auto& frame = record.frame;

	CHECK(holds_json(json{{"field", "status"}, {"equals", "ok"}}, frame));
	CHECK(holds_json(json{{"field", "attempts"}, {"equals", 4}}, frame));
	CHECK(holds_json(json{{"field", "enabled"}, {"equals", true}}, frame));
	CHECK(!holds_json(json{{"field", "enabled"}, {"equals", 1}}, frame));
	CHECK(holds_json(json{{"field", "status"}, {"not_equals", "error"}}, frame));
	CHECK(holds_json(json{{"field", "missing"}, {"not_equals", "error"}}, frame));
	CHECK(holds_json(json{{"field", "attempts"}, {"greater_than", 3},
		{"less_or_equal", 4}}, frame));
	CHECK(!holds_json(json{{"field", "attempts"}, {"greater_or_equal", 5}}, frame));
	CHECK(holds_json(json{{"field", "attempts"}, {"less_than", 4.5}}, frame));
	CHECK(holds_json(json{{"field", "service.name"}, {"exists", true}}, frame));
	CHECK(holds_json(json{{"field", "missing"}, {"exists", false}}, frame));

	const json first_fails = {{"field", "status"}, {"greater_than", 3}};
	const json second_holds = {{"field", "attempts"}, {"equals", 4}};
	// A comparison against a value of another type does not match; it does
	// not abort the rest of the condition.
	CHECK(!holds_json(first_fails, frame));
	CHECK(holds_json(json{{"any", {first_fails, second_holds}}}, frame));
	CHECK(!holds_json(json{{"all", {first_fails, second_holds}}}, frame));
	CHECK(holds_json(json{{"not", first_fails}}, frame));

	CHECK(holds_json(json{{"type", "vrl"}, {"source", ".attempts > 3"}}, frame));

	CHECK(rejects([] { Vrl::Program::conditionFromJson(
		json{{"field", "status"}, {"equal", "ok"}}); }));
	CHECK(rejects([] { Vrl::Program::conditionFromJson(
		json{{"field", "status"}}); }));
	CHECK(rejects([] { Vrl::Program::conditionFromJson(
		json{{"type", "is_log"}}); }));
}

void test_remap() {
	Vrl::Arena arena;
	{
		// Rename keeps the field's position and its value bytes.
		auto record = sample_record();
		auto frame = record.frame;
		const char* original = field(frame, "service.name")->val.data();
		CHECK(remap(R"(.service = del(."service.name"))", frame, arena) ==
			Vrl::Outcome::Ok);
		CHECK(frame.count == record.frame.count);
		CHECK(frame.elements[2].key == "service");
		CHECK(frame.elements[2].val.data() == original);
		CHECK(!field(frame, "service.name"));
	}
	{
		auto record = sample_record();
		auto frame = record.frame;
		CHECK(remap(
			".count = to_int!(.attempts_text)\n"
			".ratio = to_float!(.attempts) / 8\n"
			".retried = to_bool!(.attempts)\n"
			".code = to_string(.attempts)\n"
			".label = .status + \":\" + .code; del(.message)\n"
			".doubled = .attempts * 2",
			frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_integer(frame, "count", 17));
		auto* ratio = field(frame, "ratio");
		CHECK(ratio && ratio->type == MsgPackType::Float &&
			ratio->as_float() == 0.5);
		auto* retried = field(frame, "retried");
		CHECK(retried && retried->type == MsgPackType::Boolean &&
			retried->val[0] == 1);
		CHECK(is_text(frame, "code", "4"));
		CHECK(is_text(frame, "label", "ok:4"));
		CHECK(is_integer(frame, "doubled", 8));
		CHECK(!field(frame, "message"));
		// Fields the program did not touch still point at the input.
		CHECK(field(frame, "status")->val.data() ==
			field(record.frame, "status")->val.data());
	}
	{
		// Projection: only the listed fields remain, in the listed order.
		auto record = sample_record();
		auto frame = record.frame;
		CHECK(remap(R"(. = {"n": .attempts, "status": .status, "gone": .missing})",
			frame, arena) == Vrl::Outcome::Ok);
		CHECK(frame.count == 3);
		CHECK(frame.elements[0].key == "n" && is_integer(frame, "n", 4));
		CHECK(is_text(frame, "status", "ok"));
		CHECK(field(frame, "gone")->type == MsgPackType::Null);
	}
	{
		auto record = sample_record();
		auto frame = record.frame;
		CHECK(remap(
			"if .attempts > 10 { .level = \"high\" } else if .attempts > 3 {\n"
			"  .level = \"medium\"\n"
			"} else { .level = \"low\" }",
			frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_text(frame, "level", "medium"));
		CHECK(remap(R"(if .status == "ok" { abort })", frame, arena) ==
			Vrl::Outcome::Abort);
	}
	{
		auto record = sample_record();
		auto frame = record.frame;
		const auto program = Vrl::Program::compile(".n = to_int!(.status)");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Error);
		CHECK(program.lastError() != nullptr);
		CHECK(remap(".n = to_int(.status) ?? -1", frame, arena) ==
			Vrl::Outcome::Ok);
		CHECK(is_integer(frame, "n", -1));
		CHECK(remap(".n = 1 / 0", frame, arena) == Vrl::Outcome::Error);
	}
	CHECK(rejects([] { Vrl::Program::compile(".a.b = 1"); }));
	CHECK(rejects([] { Vrl::Program::compile("x = 1"); }));
	CHECK(rejects([] { Vrl::Program::compile(". = .status"); }));
}

void test_sample() {
	auto record = sample_record();
	{
		SampleTransform sample(json{{"rate", 3}});
		int sampled = 0;
		CHECK(sample.decide(record.frame) ==
			SampleTransform::Decision::Sampled);
		for (int i = 1; i < 9; ++i) {
			sampled += sample.decide(record.frame) ==
				SampleTransform::Decision::Sampled;
		}
		CHECK(sampled == 2);
		auto annotated = record.frame;
		sample.annotate(annotated);
		CHECK(is_text(annotated, "sample_rate", "3"));
	}
	{
		SampleTransform sample(json{{"ratio", 0.5}, {"sample_rate_key", ""}});
		int sampled = 0;
		for (int i = 0; i < 10; ++i) {
			sampled += sample.decide(record.frame) ==
				SampleTransform::Decision::Sampled;
		}
		CHECK(sampled == 5);
		CHECK(!sample.annotates());
	}
	{
		// Keyed sampling decides per key value, not per record: 1 in 4
		// of the distinct keys is kept, and each key always decides alike.
		SampleTransform sample(json{{"rate", 4}, {"key_field", "trace"}});
		int kept_keys = 0;
		for (int key = 0; key < 400; ++key) {
			Record keyed;
			keyed.text("trace", "trace-" + std::to_string(key));
			const auto first = sample.decide(keyed.frame);
			CHECK(sample.decide(keyed.frame) == first);
			kept_keys += first == SampleTransform::Decision::Sampled;
		}
		CHECK(kept_keys > 60 && kept_keys < 140);
	}
	{
		SampleTransform sample(json{{"rate", 1000},
			{"exclude", R"(.status == "ok")"}});
		sample.decide(record.frame);
		CHECK(sample.decide(record.frame) ==
			SampleTransform::Decision::Excluded);
	}
	CHECK(invalid<SampleTransform>(json{{"rate", 2}, {"ratio", 0.5}}));
	CHECK(invalid<SampleTransform>(json{{"rate", 0}}));
	CHECK(invalid<SampleTransform>(json::object()));
	CHECK(invalid<SampleTransform>(json{{"rate", 2}, {"rat", 1}}));
	CHECK(invalid<SampleTransform>(
		json{{"rate", 2}, {"group_by", "{{ service }}"}}));
}

void test_throttle() {
	constexpr uint64_t second = 1'000'000'000ull;
	auto record = sample_record();
	{
		// Vector's own throttle scenario: 2 per 5 seconds.
		ThrottleTransform throttle(json{{"threshold", 2}, {"window_secs", 5}});
		CHECK(throttle.admit(record.frame, 100 * second));
		CHECK(throttle.admit(record.frame, 100 * second));
		CHECK(!throttle.admit(record.frame, 100 * second));
		CHECK(!throttle.admit(record.frame, 102 * second));
		// A full window later the whole burst is available again.
		CHECK(throttle.admit(record.frame, 105 * second));
		CHECK(throttle.admit(record.frame, 105 * second));
		CHECK(!throttle.admit(record.frame, 105 * second));
	}
	{
		ThrottleTransform throttle(json{{"threshold", 1}, {"window_secs", 60},
			{"key_field", "{{ service.name }}"}});
		Record other;
		other.text("service.name", "billing");
		Record unkeyed;
		unkeyed.text("status", "ok");
		CHECK(throttle.admit(record.frame, second));
		CHECK(!throttle.admit(record.frame, second));
		CHECK(throttle.admit(other.frame, second));
		CHECK(throttle.admit(unkeyed.frame, second));
		CHECK(!throttle.admit(unkeyed.frame, second));
		CHECK(throttle.trackedKeys() == 2);
		// Buckets that have fully refilled are forgotten.
		CHECK(throttle.admit(other.frame, 200 * second));
		CHECK(throttle.trackedKeys() == 1);
	}
	{
		ThrottleTransform throttle(json{{"threshold", 1}, {"window_secs", 60},
			{"exclude", "exists(.attempts)"}});
		CHECK(throttle.admit(record.frame, second));
		CHECK(throttle.admit(record.frame, second));
	}
	CHECK(invalid<ThrottleTransform>(
		json{{"threshold", 0}, {"window_secs", 1}}));
	CHECK(invalid<ThrottleTransform>(json{{"threshold", 1}}));
	CHECK(invalid<ThrottleTransform>(json{{"threshold", 1},
		{"window_secs", 1}, {"key_field", "{{ service"}}));
}

void test_describe() {
	const json route = {{"route", {
		{"errors", R"(.status == "error")"},
		{"slow", {{"field", "attempts"}, {"greater_than", 3}}}}}};
	const auto ports = describeTransform("route", route);
	CHECK(ports.size() == 3);
	CHECK(ports.back().first == "_unmatched" &&
		ports.back().second == "route._unmatched");

	auto discard = route;
	discard["reroute_unmatched"] = false;
	CHECK(describeTransform("route", discard).size() == 2);

	CHECK(rejects([] { describeTransform("route",
		json{{"route", {{"_unmatched", "true"}}}}); }));
	CHECK(describeTransform("remap", json{{"source", "del(.a)"}}).empty());
	CHECK(describeTransform("remap", json{{"source", "del(.a)"},
		{"reroute_dropped", true}}).front().first == "dropped");
	CHECK(rejects([] { describeTransform("remap",
		json{{"source", "del(.a)"}, {"drop_on_eror", true}}); }));

	// Errors name the option and the position inside the VRL source.
	try {
		describeTransform("route",
			json{{"route", {{"errors", ".status ==\n  @"}}}});
		CHECK(false);
	} catch (const std::invalid_argument& error) {
		const std::string message = error.what();
		CHECK(message.find("route.errors: VRL error at line 2, column 3") == 0);
	}
}

}

int main() {
	test_conditions();
	test_declarative_conditions();
	test_remap();
	test_sample();
	test_throttle();
	test_describe();
	if (failures != 0) {
		std::cerr << failures << " transform check(s) failed\n";
		return 1;
	}
	std::cout << "transform tests passed\n";
	return 0;
}
