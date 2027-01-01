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
	CHECK(!rejects_condition(".items[0] == 1"));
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

void test_parsing_functions() {
	{
		auto record = sample_record();
		record.text("json_value",
			R"({"name":"api","count":4,"nested":{"ok":true},"items":[1,"two"]})");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".parsed = parse_json!(.json_value)");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		auto* parsed = field(frame, "parsed");
		CHECK(parsed && parsed->type == MsgPackType::Map);
		if (parsed && parsed->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(parsed->val);
			CHECK(is_text(object, "name", "api"));
			CHECK(is_integer(object, "count", 4));
			auto* nested = field(object, "nested");
			CHECK(nested && nested->type == MsgPackType::Map);
			if (nested && nested->type == MsgPackType::Map) {
				auto nested_object = parse_msgpack_map_zero_copy(nested->val);
				auto* ok = field(nested_object, "ok");
				CHECK(ok && ok->type == MsgPackType::Boolean &&
					!ok->val.empty() && ok->val[0] != 0);
			}
			auto* items = field(object, "items");
			CHECK(items && items->type == MsgPackType::Array);
		}
		CHECK(remap(".first_item = .parsed.items[1]", frame, arena) ==
			Vrl::Outcome::Ok);
		CHECK(is_text(frame, "first_item", "two"));
	}
	{
		Record record;
		record.text("regex_message", "ERROR 42");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(
			".parsed = parse_regex!(.regex_message, "
			R"(r'^(?P<level>[A-Z]+) (?P<code>[0-9]+)$'))",
			frame, arena) == Vrl::Outcome::Ok);
		auto* parsed = field(frame, "parsed");
		CHECK(parsed && parsed->type == MsgPackType::Map);
		if (parsed && parsed->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(parsed->val);
			CHECK(is_text(object, "level", "ERROR"));
			CHECK(is_text(object, "code", "42"));
		}
	}
	{
		Record record;
		record.text("syslog",
			R"(<13>1 2020-03-13T20:45:38.119Z host app 2426 ID931 [meta x="y"] hello)");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(".parsed = parse_syslog!(.syslog)",
			frame, arena) == Vrl::Outcome::Ok);
		auto* parsed = field(frame, "parsed");
		CHECK(parsed && parsed->type == MsgPackType::Map);
		if (parsed && parsed->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(parsed->val);
			CHECK(is_text(object, "facility", "user"));
			CHECK(is_text(object, "severity", "notice"));
			CHECK(is_text(object, "appname", "app"));
			CHECK(is_text(object, "message", "hello"));
			MsgPackElement meta;
			CHECK(MsgPackWalker::findMapValue(
				parsed->val, "meta", meta));
			CHECK(meta.type == MsgPackType::Map);
			if (meta.type == MsgPackType::Map) {
				MsgPackElement x;
				CHECK(MsgPackWalker::findMapValue(meta.val, "x", x));
				CHECK(x.type == MsgPackType::String && x.val == "y");
			}
		}
	}
	{
		const std::vector<std::string> ldap_lines = {
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 fd=18 ACCEPT from IP=10.24.18.55:51432 (IP=0.0.0.0:636)",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 fd=18 TLS established tls_ssf=256 ssf=256 tls_proto=TLSv1.3 tls_cipher=TLS_AES_256_GCM_SHA384",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=0 BIND dn=\"cn=svc-webapp,ou=Services,dc=example,dc=com\" method=128",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=0 RESULT tag=97 err=0 qtime=0.000018 etime=0.001420 text=",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SRCH base=\"ou=People,dc=example,dc=com\" scope=2 deref=0 filter=\"(&(objectClass=inetOrgPerson)(uid=jdoe))\"",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SRCH attr=cn mail memberOf",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SEARCH RESULT tag=101 err=0 qtime=0.000012 etime=0.002890 nentries=1 text=",
			"Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=2 UNBIND",
		};
		const auto program = Vrl::Program::compile(
			"header = parse_regex!(.line, "
			R"(r'^(?P<timestamp>[A-Z][a-z]{2} +[0-9]{1,2} [0-9:]+) (?P<host>[A-Za-z0-9_.-]+) (?P<process>[A-Za-z0-9_-]+)\[(?P<pid>[0-9]+)\]: (?P<message>.*)$'))"
			"\nfields = parse_key_value!(header.message)\n"
			".parsed = fields");
		for (const auto& line : ldap_lines) {
			Record record;
			record.text("line", line);
			auto frame = record.frame;
			Vrl::Arena arena;
			const auto result = program.run(frame, arena);
			CHECK(result == Vrl::Outcome::Ok);
		}
	}
	{
		Record record;
		record.text("json_value", R"([1, "two", false])");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(".parsed = parse_json!(.json_value)", frame, arena) ==
			Vrl::Outcome::Ok);
		auto* parsed = field(frame, "parsed");
		CHECK(parsed && parsed->type == MsgPackType::Array);
	}
	{
		json large = json::object();
		json values = json::array();
		for (int i = 0; i < 40; ++i) {
			large["key" + std::to_string(i)] = i;
			values.push_back(i);
		}
		Record record;
		record.text("json_value", large.dump())
			.text("array_value", values.dump());
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(
			".parsed = parse_json!(.json_value)\n"
			".selected = .parsed.key39\n"
			".array = parse_json!(.array_value)\n"
			".array_selected = .array[39]",
			frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_integer(frame, "selected", 39));
		CHECK(is_integer(frame, "array_selected", 39));
	}
	{
		Record record;
		record.text("key_value",
			R"(name="api service" count=4 tag=one tag=two flag)");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(".parsed = parse_key_value!(.key_value)",
			frame, arena) == Vrl::Outcome::Ok);
		auto* parsed = field(frame, "parsed");
		CHECK(parsed && parsed->type == MsgPackType::Map);
		if (parsed && parsed->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(parsed->val);
			CHECK(is_text(object, "name", "api service"));
			CHECK(is_text(object, "count", "4"));
			auto* flag = field(object, "flag");
			CHECK(flag && flag->type == MsgPackType::Boolean &&
				!flag->val.empty() && flag->val[0] != 0);
			auto* tags = field(object, "tag");
			CHECK(tags && tags->type == MsgPackType::Array);
		}
	}
	{
		Record record;
		record.text("key_value", "a:1,b:2,flag");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(
			".parsed = parse_key_value!(.key_value, \":\", \",\", "
			"\"lenient\", true)",
			frame, arena) == Vrl::Outcome::Ok);
		auto object = parse_msgpack_map_zero_copy(field(frame, "parsed")->val);
		CHECK(is_text(object, "a", "1"));
		CHECK(is_text(object, "b", "2"));
		CHECK(field(object, "flag") != nullptr);
	}
	{
		Record record;
		record.text("key_value", "a:1,b:2");
		Vrl::Arena arena;
		auto frame = record.frame;
		CHECK(remap(
			".parsed = parse_key_value!(.key_value, "
			"field_delimiter: \",\", key_value_delimiter: \":\")",
			frame, arena) == Vrl::Outcome::Ok);
		auto object = parse_msgpack_map_zero_copy(field(frame, "parsed")->val);
		CHECK(is_text(object, "a", "1"));
		CHECK(is_text(object, "b", "2"));
	}
	{
		Record record;
		record.text("key_value", "missing_delimiter");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".parsed = parse_key_value!(.key_value, \"=\", \" \", "
			"\"lenient\", false)");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Error);
		CHECK(program.lastError() &&
			std::string_view(program.lastError()).find("parse_key_value") !=
				std::string_view::npos);
	}
	{
		Record record;
		record.text("message",
			R"(service.name=checkout,metric_name=cpu,payload="{\"scopeMetrics\":[{\"metrics\":[{\"name\":\"cpu\",\"gauge\":{\"dataPoints\":[{\"asDouble\":1.5}]}}]}]}")");
		Vrl::Arena arena;
		auto frame = record.frame;
		const auto source =
			R"(parsed_kv = parse_key_value!(.message, key_value_delimiter: "=", field_delimiter: ",")
.service_name = parsed_kv."service.name"
.metric_name = parsed_kv.metric_name
payload = parse_json!(parsed_kv.payload)
metric = payload.scopeMetrics[0].metrics[0]
.extracted_metric_name = metric.name
.gauge_data_point = metric.gauge.dataPoints[0].asDouble ?? metric.gauge.dataPoints[0].asInt
del(.message))";
		auto program = Vrl::Program::compile(source);
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_text(frame, "service_name", "checkout"));
		CHECK(is_text(frame, "metric_name", "cpu"));
		CHECK(is_text(frame, "extracted_metric_name", "cpu"));
		auto* point = field(frame, "gauge_data_point");
		CHECK(point && point->type == MsgPackType::Float &&
			point->as_float() == 1.5);
		CHECK(!field(frame, "message"));
		CHECK(!field(frame, "parsed_kv"));
		CHECK(!field(frame, "payload"));
		CHECK(!field(frame, "metric"));
	}
	{
		Record record;
		record.text("json_value", "{invalid");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".parsed = parse_json!(.json_value)");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Error);
		CHECK(program.lastError() &&
			std::string_view(program.lastError()).find("parse_json") !=
				std::string_view::npos);
	}
}

void test_object_merge() {
	{
		Record record;
		record.text("left_json", R"({"left":1,"shared":"left"})")
			.text("right_json", R"({"right":2,"shared":"right"})");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			"left = parse_json!(.left_json)\n"
			"right = parse_json!(.right_json)\n"
			".merged = left | right");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		auto* merged = field(frame, "merged");
		CHECK(merged && merged->type == MsgPackType::Map);
		if (merged && merged->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(merged->val);
			CHECK(is_integer(object, "left", 1));
			CHECK(is_integer(object, "right", 2));
			CHECK(is_text(object, "shared", "right"));
		}
	}
	{
		json left = json::object();
		for (int i = 0; i < 40; ++i) {
			left["key" + std::to_string(i)] = i;
		}
		Record record;
		record.text("left_json", left.dump())
			.text("right_json", R"({"extra":41})");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".target = parse_json!(.left_json)\n"
			"right = parse_json!(.right_json)\n"
			".target |= right\n"
			".selected = .target.key39");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_integer(frame, "selected", 39));
	}
	{
		Record record;
		record.text("right_json", R"({"added":2,"status":"merged"})");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			"right = parse_json!(.right_json)\n"
			". |= right");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_text(frame, "status", "merged"));
		CHECK(is_integer(frame, "added", 2));
	}
	{
		Record record;
		record.text("left_json", R"({"left":1})")
			.text("right_json", R"({"right":2})");
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".target = parse_json!(.left_json)\n"
			"right = parse_json!(.right_json)\n"
			".target |= right");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		auto* target = field(frame, "target");
		CHECK(target && target->type == MsgPackType::Map);
		if (target && target->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(target->val);
			CHECK(is_integer(object, "left", 1));
			CHECK(is_integer(object, "right", 2));
		}
	}
	{
		auto record = sample_record();
		Vrl::Arena arena;
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			". |= .status + \" suffix\"");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Error);
		CHECK(program.lastError() &&
			std::string_view(program.lastError()).find(
				"object merge requires") != std::string_view::npos);
	}
}

void test_first_batch_functions() {
	Record record;
	record.text("text", "  foobar  ")
		.text("json_value", R"({"name":"api","nested":{"value":7}})")
		.text("array_value", "[1,2,3]")
		.text("path_value", R"(["nested","value"])")
		.text("empty_value", "[]")
		.text("blank", " \n ");
	Vrl::Arena arena;
	auto frame = record.frame;
	const auto source =
		".parsed = parse_json!(.json_value)\n"
		".array = parse_json!(.array_value)\n"
		"path = parse_json!(.path_value)\n"
		"obj = object!(.parsed)\n"
		"arr = array!(.array)\n"
		".trimmed = strip_whitespace!(.text)\n"
		".sliced = slice!(.text, 2, 5)\n"
		".truncated = truncate!(.text, 4, \"...\")\n"
		".map_length = length(obj)\n"
		".array_length = length(arr)\n"
		".is_obj = is_object(obj)\n"
		".is_arr = is_array(arr)\n"
		".is_nullish = is_nullish(.blank)\n"
		".is_empty = is_empty(parse_json!(.empty_value))\n"
		".got = get!(obj, path)\n"
		".included = includes!(arr, 2)\n"
		".position = find!(.text, \"bar\")\n"
		".absolute = abs(-4)\n"
		".ceiled = ceil!(4.345, 2)\n"
		".floored = floor!(4.345, 2)\n"
		".rounded = round!(4.345, 2)\n"
		".remainder = mod!(5, 2)\n"
		".parsed_int = parse_int!(\"0x2a\")";
	auto batch_program = Vrl::Program::compile(source);
	const auto batch_result = batch_program.run(frame, arena);
	CHECK(batch_result == Vrl::Outcome::Ok);
	CHECK(is_text(frame, "trimmed", "foobar"));
	CHECK(is_text(frame, "sliced", "foo"));
	CHECK(is_text(frame, "truncated", "  fo..."));
	CHECK(is_integer(frame, "map_length", 2));
	CHECK(is_integer(frame, "array_length", 3));
	auto* is_obj = field(frame, "is_obj");
	auto* is_arr = field(frame, "is_arr");
	auto* is_nullish = field(frame, "is_nullish");
	auto* is_empty = field(frame, "is_empty");
	auto check_true = [](const MsgPackElement* value) {
		return value && value->type == MsgPackType::Boolean &&
			!value->val.empty() && value->val[0] != 0;
	};
	CHECK(check_true(is_obj));
	CHECK(check_true(is_arr));
	CHECK(check_true(is_nullish));
	CHECK(check_true(is_empty));
	CHECK(is_integer(frame, "got", 7));
	CHECK(check_true(field(frame, "included")));
	CHECK(is_integer(frame, "position", 5));
	CHECK(is_integer(frame, "absolute", 4));
	auto* ceiled = field(frame, "ceiled");
	auto* floored = field(frame, "floored");
	auto* rounded = field(frame, "rounded");
	CHECK(ceiled && ceiled->type == MsgPackType::Float &&
		ceiled->as_float() == 4.35);
	CHECK(floored && floored->type == MsgPackType::Float &&
		floored->as_float() == 4.34);
	CHECK(rounded && rounded->type == MsgPackType::Float &&
		rounded->as_float() == 4.35);
	CHECK(is_integer(frame, "remainder", 1));
	CHECK(is_integer(frame, "parsed_int", 42));
}

void test_batch_two_functions() {
	auto record = sample_record();
	Vrl::Arena arena;
	auto frame = record.frame;
	const auto source =
		".object_value = {\"a\": 1, \"shared\": \"old\"}\n"
		".array_value = [\"one\", \"two\"]\n"
		".encoded = encode_json!(.object_value)\n"
		".merged = merge!(.object_value, {\"b\": 2, \"shared\": \"new\"})\n"
		".replaced = replace!(\"banana\", \"a\", \"o\", count: 1)\n"
		".parts = split!(\"one,two,three\", \",\", limit: 2)\n"
		".joined = join!(.parts, \"|\")\n"
		".keys = keys(.object_value)\n"
		".values = values(.object_value)\n"
		".pushed = push!(.array_value, \"three\")\n"
		".appended = append!(.array_value, [\"three\", \"four\"])\n"
		".compact = compact!([1, null, \"\", []])\n"
		".flattened = flatten!({\"parent\":{\"child\":1},"
			"\"keep\":{\"nested\":2}}, except: [\"keep\"])";
	CHECK(remap(source, frame, arena) == Vrl::Outcome::Ok);
	CHECK(is_text(frame, "encoded", "{\"a\":1,\"shared\":\"old\"}"));
	CHECK(is_text(frame, "replaced", "bonana"));
	CHECK(is_text(frame, "joined", "one|two,three"));
	auto* keys = field(frame, "keys");
	auto* values = field(frame, "values");
	auto* pushed = field(frame, "pushed");
	auto* appended = field(frame, "appended");
	CHECK(keys && keys->type == MsgPackType::Array);
	CHECK(values && values->type == MsgPackType::Array);
	CHECK(pushed && pushed->type == MsgPackType::Array);
	CHECK(appended && appended->type == MsgPackType::Array);
	size_t count = 0;
	CHECK(keys && MsgPackWalker::containerLength(keys->val, false, count) &&
		count == 2);
	CHECK(values && MsgPackWalker::containerLength(values->val, false, count) &&
		count == 2);
	CHECK(pushed && MsgPackWalker::containerLength(pushed->val, false, count) &&
		count == 3);
	CHECK(appended &&
		MsgPackWalker::containerLength(appended->val, false, count) &&
		count == 4);
	auto* compact = field(frame, "compact");
	CHECK(compact && compact->type == MsgPackType::Array &&
		MsgPackWalker::containerLength(compact->val, false, count) &&
		count == 1);
	auto* flattened = field(frame, "flattened");
	CHECK(flattened && flattened->type == MsgPackType::Map);
	if (flattened && flattened->type == MsgPackType::Map) {
		MsgPackElement child;
		MsgPackElement keep;
		CHECK(MsgPackWalker::findMapValue(
			flattened->val, "parent.child", child));
		CHECK(child.type == MsgPackType::Integer && child.as_int() == 1);
		CHECK(MsgPackWalker::findMapValue(
			flattened->val, "keep", keep));
	}
	auto* merged = field(frame, "merged");
	CHECK(merged && merged->type == MsgPackType::Map);
	if (merged && merged->type == MsgPackType::Map) {
		auto object = parse_msgpack_map_zero_copy(merged->val);
		CHECK(is_integer(object, "a", 1));
		CHECK(is_integer(object, "b", 2));
		CHECK(is_text(object, "shared", "new"));
	}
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
	{
		auto record = sample_record();
		auto frame = record.frame;
		CHECK(remap(
			".parsed, .error = to_int(.status)\n"
			".ok, .no_error = to_int(.attempts_text)",
			frame, arena) == Vrl::Outcome::Ok);
		CHECK(field(frame, "parsed") &&
			field(frame, "parsed")->type == MsgPackType::Null);
		CHECK(is_text(frame, "error", "to_int: the string is not an integer"));
		CHECK(is_integer(frame, "ok", 17));
		CHECK(field(frame, "no_error") &&
			field(frame, "no_error")->type == MsgPackType::Null);
	}
	{
		auto record = sample_record();
		auto frame = record.frame;
		auto program = Vrl::Program::compile(
			".nested = {\"value\": 1, \"array\": [1, 2]}\n"
			".nested.value = 7\n"
			".nested.array[1] = 9\n"
			".removed = del(.nested.value)");
		const auto nested_result = program.run(frame, arena);
		CHECK(nested_result == Vrl::Outcome::Ok);
		auto* nested = field(frame, "nested");
		CHECK(nested && nested->type == MsgPackType::Map);
		if (nested && nested->type == MsgPackType::Map) {
			auto object = parse_msgpack_map_zero_copy(nested->val);
			MsgPackElement array;
			CHECK(MsgPackWalker::findMapValue(
				nested->val, "array", array));
			if (array.type == MsgPackType::Array) {
				MsgPackElement element;
				CHECK(MsgPackWalker::findArrayValue(
					array.val, 1, element));
				CHECK(element.type == MsgPackType::Integer &&
					element.as_int() == 9);
			}
			CHECK(!field(object, "value"));
		}
		CHECK(is_integer(frame, "removed", 7));
	}
	{
		auto record = sample_record();
		auto frame = record.frame;
		auto program = Vrl::Program::compile("x = 1\n.y = x");
		CHECK(program.run(frame, arena) == Vrl::Outcome::Ok);
		CHECK(is_integer(frame, "y", 1));
		CHECK(!field(frame, "x"));
	}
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
	test_parsing_functions();
	test_object_merge();
	test_first_batch_functions();
	test_batch_two_functions();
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
