#include "rapid_ingestor_vrl.hh"

#include <algorithm>
#include <array>
#include <charconv>
#include <cctype>
#include <cmath>
#include <cstring>
#include <deque>
#include <limits>
#include <regex>

#include <fmt/format.h>

#include "nlohmann/json.hpp"

namespace RapidIngestor::Vrl {

char* Arena::allocate(size_t size) {
	if (size > ARENA_BLOCK_BYTES) {
		_large.emplace_back(new char[size]);
		return _large.back().get();
	}
	if (_block >= _blocks.size() || _offset + size > ARENA_BLOCK_BYTES) {
		if (_block < _blocks.size()) {
			++_block;
		}
		if (_block == _blocks.size()) {
			_blocks.emplace_back(new char[ARENA_BLOCK_BYTES]);
		}
		_offset = 0;
	}
	char* result = _blocks[_block].get() + _offset;
	_offset += size;
	return result;
}

std::string_view Arena::store(std::string_view value) {
	if (value.empty()) {
		return {};
	}
	char* target = allocate(value.size());
	std::memcpy(target, value.data(), value.size());
	return std::string_view(target, value.size());
}

namespace {

constexpr uint32_t NONE = std::numeric_limits<uint32_t>::max();
constexpr uint16_t MAX_DEPTH = 256;
constexpr size_t FLOAT_TEXT_BYTES = 512;
const char FALSE_BYTE = 0;
const char TRUE_BYTE = 1;

size_t formatFloatInto(char* buffer, size_t size, double value) {
	auto [end, error] = std::to_chars(buffer, buffer + size, value,
		std::chars_format::fixed);
	if (error != std::errc()) {
		buffer[0] = '0';
		return 1;
	}
	return static_cast<size_t>(end - buffer);
}

void encodeBigEndian(uint64_t bits, char* out) {
	bits = __builtin_bswap64(bits);
	std::memcpy(out, &bits, sizeof(bits));
}

uint64_t floatBits(double value) {
	uint64_t bits;
	std::memcpy(&bits, &value, sizeof(bits));
	return bits;
}

enum class Kind : uint8_t { Null, Boolean, Integer, Float, Bytes, Opaque };

struct Value {
	Kind kind = Kind::Null;
	// Record type of an Opaque value (Map or Array), carried through unchanged.
	MsgPackType opaque = MsgPackType::Map;
	union {
		bool boolean;
		int64_t integer;
		double real;
	};
	// Bytes payload or Opaque raw span. For an Integer or Float read from a
	// record or a literal: its wire bytes, so storing it back needs no encoding.
	std::string_view bytes;

	Value() noexcept : integer(0) {}

	// These write the result in place. On the evaluation path a value is
	// never built as a temporary and then copied: copying a struct that was
	// just written field by field defeats store-to-load forwarding.
	void setNull() noexcept { kind = Kind::Null; }
	void setBoolean(bool value) noexcept {
		kind = Kind::Boolean;
		boolean = value;
	}
	void setInteger(int64_t value) noexcept {
		kind = Kind::Integer;
		integer = value;
		bytes = {};
	}
	void setBytes(std::string_view value) noexcept {
		kind = Kind::Bytes;
		bytes = value;
	}

	static Value ofBoolean(bool value) noexcept {
		Value result;
		result.kind = Kind::Boolean;
		result.boolean = value;
		return result;
	}
	static Value ofInteger(int64_t value) noexcept {
		Value result;
		result.kind = Kind::Integer;
		result.integer = value;
		return result;
	}
	static Value ofFloat(double value) noexcept {
		Value result;
		result.kind = Kind::Float;
		result.real = std::isnan(value) ? 0.0 : value;
		return result;
	}
	static Value ofBytes(std::string_view value) noexcept {
		Value result;
		result.kind = Kind::Bytes;
		result.bytes = value;
		return result;
	}
};

bool isNumber(const Value& value) noexcept {
	return value.kind == Kind::Integer || value.kind == Kind::Float;
}

double asDouble(const Value& value) noexcept {
	return value.kind == Kind::Integer
		? static_cast<double>(value.integer) : value.real;
}

inline void readElement(const MsgPackElement& element, Value& out) noexcept {
	switch (element.type) {
		case MsgPackType::String:
			out.setBytes(element.val);
			return;
		case MsgPackType::Integer:
			out.kind = Kind::Integer;
			out.integer = element.val.empty() ? 0 : element.as_int();
			out.bytes = element.val;
			return;
		case MsgPackType::Boolean:
			out.setBoolean(!element.val.empty() && element.val[0] != 0);
			return;
		case MsgPackType::Float:
			out.kind = Kind::Float;
			out.real = element.as_float();
			out.bytes = element.val;
			return;
		case MsgPackType::Null:
			out.setNull();
			return;
		default:
			out.kind = Kind::Opaque;
			out.opaque = element.type;
			out.bytes = element.val;
			return;
	}
}

inline Value fromElement(const MsgPackElement& element) noexcept {
	Value result;
	readElement(element, result);
	return result;
}

// VRL compares integers and floats numerically; any other pair of different
// types is unequal.
bool looseEquals(const Value& left, const Value& right) noexcept {
	if (isNumber(left) && isNumber(right) && left.kind != right.kind) {
		return asDouble(left) == asDouble(right);
	}
	if (left.kind != right.kind) {
		return false;
	}
	switch (left.kind) {
		case Kind::Null: return true;
		case Kind::Boolean: return left.boolean == right.boolean;
		case Kind::Integer: return left.integer == right.integer;
		case Kind::Float: return left.real == right.real;
		case Kind::Bytes: return left.bytes == right.bytes;
		case Kind::Opaque:
			return left.opaque == right.opaque && left.bytes == right.bytes;
	}
	return false;
}

// False when the operands cannot be ordered (a runtime error in VRL).
bool order(const Value& left, const Value& right, int& result) noexcept {
	if (left.kind == Kind::Integer && right.kind == Kind::Integer) {
		result = (left.integer > right.integer) - (left.integer < right.integer);
		return true;
	}
	if (isNumber(left) && isNumber(right)) {
		const double a = asDouble(left);
		const double b = asDouble(right);
		result = (a > b) - (a < b);
		return true;
	}
	if (left.kind == Kind::Bytes && right.kind == Kind::Bytes) {
		const int compared = left.bytes.compare(right.bytes);
		result = (compared > 0) - (compared < 0);
		return true;
	}
	return false;
}

char lowerAscii(char c) noexcept {
	return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
}

char upperAscii(char c) noexcept {
	return (c >= 'a' && c <= 'z') ? static_cast<char>(c - ('a' - 'A')) : c;
}

bool equalsFold(std::string_view left, std::string_view right) noexcept {
	if (left.size() != right.size()) {
		return false;
	}
	for (size_t i = 0; i < left.size(); ++i) {
		if (lowerAscii(left[i]) != lowerAscii(right[i])) {
			return false;
		}
	}
	return true;
}

bool containsFold(std::string_view haystack, std::string_view needle) noexcept {
	if (needle.size() > haystack.size()) {
		return false;
	}
	for (size_t i = 0; i + needle.size() <= haystack.size(); ++i) {
		if (equalsFold(haystack.substr(i, needle.size()), needle)) {
			return true;
		}
	}
	return false;
}

bool decodeUtf8(std::string_view text, size_t offset, uint32_t& codepoint,
	size_t& width) noexcept {
	if (offset >= text.size()) {
		return false;
	}
	const auto first = static_cast<unsigned char>(text[offset]);
	if (first < 0x80) {
		codepoint = first;
		width = 1;
		return true;
	}
	if (first >= 0xc2 && first <= 0xdf) {
		width = 2;
		codepoint = first & 0x1f;
	} else if (first >= 0xe0 && first <= 0xef) {
		width = 3;
		codepoint = first & 0x0f;
	} else if (first >= 0xf0 && first <= 0xf4) {
		width = 4;
		codepoint = first & 0x07;
	} else {
		codepoint = first;
		width = 1;
		return true;
	}
	if (offset + width > text.size()) {
		codepoint = first;
		width = 1;
		return true;
	}
	for (size_t i = 1; i < width; ++i) {
		const auto next = static_cast<unsigned char>(text[offset + i]);
		if ((next & 0xc0) != 0x80) {
			codepoint = first;
			width = 1;
			return true;
		}
		codepoint = (codepoint << 6) | (next & 0x3f);
	}
	if ((width == 2 && codepoint < 0x80) ||
		(width == 3 && codepoint < 0x800) ||
		(width == 4 && codepoint < 0x10000) ||
		codepoint > 0x10ffff ||
		(codepoint >= 0xd800 && codepoint <= 0xdfff)) {
		codepoint = first;
		width = 1;
	}
	return true;
}

bool unicodeWhitespace(uint32_t codepoint) noexcept {
	return codepoint == 0x09 || codepoint == 0x0a ||
		codepoint == 0x0b || codepoint == 0x0c ||
		codepoint == 0x0d || codepoint == 0x20 ||
		codepoint == 0x85 || codepoint == 0xa0 ||
		codepoint == 0x1680 ||
		(codepoint >= 0x2000 && codepoint <= 0x200a) ||
		codepoint == 0x2028 || codepoint == 0x2029 ||
		codepoint == 0x202f || codepoint == 0x205f ||
		codepoint == 0x3000;
}

size_t utf8Length(std::string_view text) noexcept {
	size_t count = 0;
	for (size_t offset = 0; offset < text.size(); ++count) {
		uint32_t codepoint = 0;
		size_t width = 1;
		decodeUtf8(text, offset, codepoint, width);
		offset += width;
	}
	return count;
}

size_t utf8PrefixBytes(std::string_view text, size_t characters) noexcept {
	size_t offset = 0;
	while (offset < text.size() && characters != 0) {
		uint32_t codepoint = 0;
		size_t width = 1;
		decodeUtf8(text, offset, codepoint, width);
		offset += width;
		--characters;
	}
	return offset;
}

bool parseInteger(std::string_view text, int64_t& out) noexcept {
	if (!text.empty() && text.front() == '+') {
		text.remove_prefix(1);
		if (!text.empty() && text.front() == '-') {
			return false;
		}
	}
	if (text.empty()) {
		return false;
	}
	auto [end, error] = std::from_chars(
		text.data(), text.data() + text.size(), out);
	return error == std::errc() && end == text.data() + text.size();
}

bool parseFloat(std::string_view text, double& out) noexcept {
	if (!text.empty() && text.front() == '+') {
		text.remove_prefix(1);
		if (!text.empty() && text.front() == '-') {
			return false;
		}
	}
	if (text.empty()) {
		return false;
	}
	auto [end, error] = std::from_chars(
		text.data(), text.data() + text.size(), out);
	return error == std::errc() && end == text.data() + text.size() &&
		!std::isnan(out);
}

// Vector's string-to-boolean conversion.
bool parseBoolean(std::string_view text, bool& out) noexcept {
	static constexpr std::string_view truthy[] = {"true", "t", "yes", "y"};
	static constexpr std::string_view falsy[] = {"false", "f", "no", "n"};
	for (auto candidate : truthy) {
		if (equalsFold(text, candidate)) {
			out = true;
			return true;
		}
	}
	for (auto candidate : falsy) {
		if (equalsFold(text, candidate)) {
			out = false;
			return true;
		}
	}
	int64_t number = 0;
	if (parseInteger(text, number)) {
		out = number != 0;
		return true;
	}
	return false;
}

void appendBigEndian(std::string& out, uint64_t value, size_t bytes) {
	for (size_t i = bytes; i > 0; --i) {
		out.push_back(static_cast<char>(value >> ((i - 1) * 8)));
	}
}

void appendMsgPackString(std::string_view value, std::string& out) {
	if (value.size() <= 31) {
		out.push_back(static_cast<char>(0xa0 | value.size()));
	} else if (value.size() <= std::numeric_limits<uint8_t>::max()) {
		out.push_back(static_cast<char>(0xd9));
		out.push_back(static_cast<char>(value.size()));
	} else if (value.size() <= std::numeric_limits<uint16_t>::max()) {
		out.push_back(static_cast<char>(0xda));
		appendBigEndian(out, value.size(), 2);
	} else if (value.size() <= std::numeric_limits<uint32_t>::max()) {
		out.push_back(static_cast<char>(0xdb));
		appendBigEndian(out, value.size(), 4);
	} else {
		throw std::invalid_argument("string is too large for MessagePack");
	}
	out.append(value.data(), value.size());
}

void appendJsonMsgPack(const nlohmann::json& value, std::string& out,
	size_t depth = 0) {
	if (depth > 64) {
		throw std::invalid_argument("JSON is nested too deeply");
	}
	if (value.is_null()) {
		out.push_back(static_cast<char>(0xc0));
		return;
	}
	if (value.is_boolean()) {
		out.push_back(static_cast<char>(value.get<bool>() ? 0xc3 : 0xc2));
		return;
	}
	if (value.is_string()) {
		appendMsgPackString(value.get_ref<const std::string&>(), out);
		return;
	}
	if (value.is_number_unsigned()) {
		const auto number = value.get<uint64_t>();
		if (number > static_cast<uint64_t>(
				std::numeric_limits<int64_t>::max())) {
			throw std::invalid_argument("JSON integer is out of range");
		}
		out.push_back(static_cast<char>(0xd3));
		appendBigEndian(out, number, 8);
		return;
	}
	if (value.is_number_integer()) {
		out.push_back(static_cast<char>(0xd3));
		appendBigEndian(out, static_cast<uint64_t>(value.get<int64_t>()), 8);
		return;
	}
	if (value.is_number_float()) {
		out.push_back(static_cast<char>(0xcb));
		uint64_t bits = 0;
		const double number = value.get<double>();
		std::memcpy(&bits, &number, sizeof(bits));
		appendBigEndian(out, bits, 8);
		return;
	}
	if (value.is_array()) {
		if (value.size() <= 15) {
			out.push_back(static_cast<char>(0x90 | value.size()));
		} else if (value.size() <= std::numeric_limits<uint16_t>::max()) {
			out.push_back(static_cast<char>(0xdc));
			appendBigEndian(out, value.size(), 2);
		} else if (value.size() <= std::numeric_limits<uint32_t>::max()) {
			out.push_back(static_cast<char>(0xdd));
			appendBigEndian(out, value.size(), 4);
		} else {
			throw std::invalid_argument("array is too large for MessagePack");
		}
		for (const auto& item : value) {
			appendJsonMsgPack(item, out, depth + 1);
		}
		return;
	}
	if (value.is_object()) {
		if (value.size() <= 15) {
			out.push_back(static_cast<char>(0x80 | value.size()));
		} else if (value.size() <= std::numeric_limits<uint16_t>::max()) {
			out.push_back(static_cast<char>(0xde));
			appendBigEndian(out, value.size(), 2);
		} else if (value.size() <= std::numeric_limits<uint32_t>::max()) {
			out.push_back(static_cast<char>(0xdf));
			appendBigEndian(out, value.size(), 4);
		} else {
			throw std::invalid_argument("object is too large for MessagePack");
		}
		for (const auto& [key, item] : value.items()) {
			appendMsgPackString(key, out);
			appendJsonMsgPack(item, out, depth + 1);
		}
		return;
	}
	throw std::invalid_argument("unsupported JSON value");
}

void appendValueMsgPack(const Value& value, std::string& out) {
	switch (value.kind) {
		case Kind::Null:
			out.push_back(static_cast<char>(0xc0));
			return;
		case Kind::Boolean:
			out.push_back(static_cast<char>(
				value.boolean ? 0xc3 : 0xc2));
			return;
		case Kind::Integer:
			out.push_back(static_cast<char>(0xd3));
			appendBigEndian(out, static_cast<uint64_t>(value.integer), 8);
			return;
		case Kind::Float: {
			out.push_back(static_cast<char>(0xcb));
			uint64_t bits = 0;
			std::memcpy(&bits, &value.real, sizeof(bits));
			appendBigEndian(out, bits, 8);
			return;
		}
		case Kind::Bytes:
			appendMsgPackString(value.bytes, out);
			return;
		case Kind::Opaque:
			out.append(value.bytes.data(), value.bytes.size());
			return;
	}
}

size_t skipSpaces(std::string_view input, size_t pos) {
	while (pos < input.size() &&
		(input[pos] == ' ' || input[pos] == '\t')) {
		++pos;
	}
	return pos;
}

std::string trimSpaces(std::string_view value) {
	size_t first = 0;
	size_t last = value.size();
	while (first < last &&
		(value[first] == ' ' || value[first] == '\t')) {
		++first;
	}
	while (last > first &&
		(value[last - 1] == ' ' || value[last - 1] == '\t')) {
		--last;
	}
	return std::string(value.substr(first, last - first));
}

std::string parseQuotedKeyValue(std::string_view input, size_t& pos) {
	const char quote = input[pos++];
	std::string result;
	while (pos < input.size()) {
		const char value = input[pos++];
		if (value == quote) {
			return result;
		}
		if (value != '\\') {
			result.push_back(value);
			continue;
		}
		if (pos == input.size()) {
			result.push_back('\\');
			break;
		}
		const char escaped = input[pos++];
		switch (escaped) {
			case 'n': result.push_back('\n'); break;
			case '\\': result.push_back('\\'); break;
			case '"': result.push_back('"'); break;
			case '\'': result.push_back('\''); break;
			default:
				result.push_back('\\');
				result.push_back(escaped);
				break;
		}
	}
	throw std::invalid_argument("unterminated quoted key-value field");
}

nlohmann::json parseKeyValueText(std::string_view input,
	std::string_view key_value_delimiter, std::string_view field_delimiter,
	std::string_view whitespace, bool accept_standalone_key) {
	if (input.empty()) {
		throw std::invalid_argument("key-value input must not be empty");
	}
	if (key_value_delimiter.empty() || field_delimiter.empty()) {
		throw std::invalid_argument("key-value delimiters must not be empty");
	}
	if (whitespace != "lenient" && whitespace != "strict") {
		throw std::invalid_argument(
			"whitespace must be either 'lenient' or 'strict'");
	}
	const bool lenient = whitespace == "lenient";
	nlohmann::json result = nlohmann::json::object();
	size_t pos = 0;
	bool parsed_any = false;
	while (true) {
		pos = skipSpaces(input, pos);
		if (pos == input.size()) {
			if (!parsed_any) {
				throw std::invalid_argument("key-value input has no fields");
			}
			break;
		}

		std::string key;
		if (input[pos] == '"' || input[pos] == '\'') {
			key = parseQuotedKeyValue(input, pos);
		} else {
			size_t key_end = input.find(key_value_delimiter, pos);
			const size_t field_end = input.find(field_delimiter, pos);
			if (field_end != std::string_view::npos &&
				(key_end == std::string_view::npos || field_end < key_end)) {
				key_end = field_end;
			}
			if (key_end == std::string_view::npos) {
				key_end = input.size();
			}
			key = trimSpaces(input.substr(pos, key_end - pos));
			pos = key_end;
		}
		if (key.empty()) {
			throw std::invalid_argument("key-value key must not be empty");
		}

		if (lenient) {
			const size_t delimiter = skipSpaces(input, pos);
			if (input.substr(delimiter).starts_with(
				key_value_delimiter)) {
				pos = delimiter;
			}
		}
		const bool has_value = input.substr(pos).starts_with(
			key_value_delimiter);
		if (has_value) {
			pos += key_value_delimiter.size();
			if (lenient) {
				pos = skipSpaces(input, pos);
			}
		} else if (!accept_standalone_key) {
			throw std::invalid_argument(
				"key-value field is missing its key-value delimiter");
		}

		nlohmann::json value = true;
		if (has_value) {
			if (pos < input.size() &&
				(input[pos] == '"' || input[pos] == '\'')) {
				std::string parsed = parseQuotedKeyValue(input, pos);
				if (pos < input.size()) {
					size_t after = pos;
					if (field_delimiter != " ") {
						after = skipSpaces(input, after);
					}
					if (after < input.size() &&
						!input.substr(after).starts_with(field_delimiter)) {
						throw std::invalid_argument(
							"quoted key-value value is not terminated");
					}
				}
				value = std::move(parsed);
			} else {
				size_t value_end = input.find(field_delimiter, pos);
				if (value_end == std::string_view::npos) {
					value_end = input.size();
				}
				value = trimSpaces(input.substr(pos, value_end - pos));
				pos = value_end;
			}
		}

		auto existing = result.find(key);
		if (existing == result.end()) {
			result[key] = std::move(value);
		} else if (value.is_boolean() && value.get<bool>()) {
			// A standalone duplicate does not replace a value.
		} else if (existing->is_boolean() && existing->get<bool>()) {
			*existing = std::move(value);
		} else if (existing->is_array()) {
			existing->push_back(std::move(value));
		} else {
			nlohmann::json values = nlohmann::json::array();
			values.push_back(*existing);
			values.push_back(std::move(value));
			*existing = std::move(values);
		}
		parsed_any = true;

		if (pos == input.size()) {
			break;
		}
		if (field_delimiter == " ") {
			const size_t before = pos;
			pos = skipSpaces(input, pos);
			if (pos == before) {
				throw std::invalid_argument(
					"key-value fields are not separated");
			}
		} else {
			pos = skipSpaces(input, pos);
			if (!input.substr(pos).starts_with(field_delimiter)) {
				throw std::invalid_argument(
					"key-value fields are not separated");
			}
			pos += field_delimiter.size();
		}
	}
	return result;
}

struct RegexPattern {
	std::string source;
	std::vector<std::string> names;
};

RegexPattern translateNamedRegex(std::string_view source) {
	RegexPattern result;
	for (size_t i = 0; i < source.size();) {
		const char c = source[i++];
		if (c == '\\') {
			result.source.push_back(c);
			if (i < source.size()) {
				result.source.push_back(source[i++]);
			}
			continue;
		}
		if (c == '[') {
			result.source.push_back(c);
			while (i < source.size()) {
				const char item = source[i++];
				result.source.push_back(item);
				if (item == '\\' && i < source.size()) {
					result.source.push_back(source[i++]);
				} else if (item == ']') {
					break;
				}
			}
			continue;
		}
		if (c != '(') {
			result.source.push_back(c);
			continue;
		}
		if (source.substr(i).starts_with("?P<")) {
			const size_t name_start = i + 3;
			const size_t close = source.find('>', name_start);
			if (close == std::string_view::npos || close == name_start) {
				throw std::invalid_argument(
					"parse_regex: unterminated named capture");
			}
			result.names.emplace_back(source.substr(
				name_start, close - name_start));
			result.source.push_back('(');
			i = close + 1;
		} else if (source.substr(i).starts_with("?<") &&
			i + 2 < source.size() && source[i + 2] != '=' &&
			source[i + 2] != '!') {
			const size_t name_start = i + 2;
			const size_t close = source.find('>', name_start);
			if (close == std::string_view::npos || close == name_start) {
				throw std::invalid_argument(
					"parse_regex: unterminated named capture");
			}
			result.names.emplace_back(source.substr(
				name_start, close - name_start));
			result.source.push_back('(');
			i = close + 1;
		} else if (source.substr(i).starts_with("?:")) {
			// std::regex has no non-capturing groups. Translating this
			// construct preserves matching but exposes it as a numeric group.
			result.names.emplace_back();
			result.source.push_back('(');
			i += 2;
		} else {
			result.names.emplace_back();
			result.source.push_back('(');
		}
	}
	return result;
}

nlohmann::json parseRegexText(std::string_view input,
	std::string_view pattern, bool numeric_groups) {
	const auto translated = translateNamedRegex(pattern);
	std::regex expression(translated.source, std::regex_constants::ECMAScript);
	std::match_results<std::string_view::const_iterator> matches;
	if (!std::regex_search(input.begin(), input.end(), matches, expression)) {
		throw std::invalid_argument(
			"parse_regex: could not find any pattern matches");
	}
	nlohmann::json result = nlohmann::json::object();
	for (size_t i = 1; i < matches.size(); ++i) {
		const std::string value = matches[i].matched
			? std::string(matches[i].first, matches[i].second) : "";
		if (i - 1 < translated.names.size() &&
			!translated.names[i - 1].empty()) {
			result[translated.names[i - 1]] = value;
		}
		if (numeric_groups) {
			result[std::to_string(i)] = matches[i].matched
				? nlohmann::json(value) : nlohmann::json(nullptr);
		}
	}
	if (numeric_groups) {
		result["0"] = std::string(matches[0].first, matches[0].second);
	}
	return result;
}

std::string syslogPriorityName(int value, bool severity) {
	static constexpr std::string_view facilities[] = {
		"kern", "user", "mail", "daemon", "auth", "syslog", "lpr", "news",
		"uucp", "cron", "authpriv", "ftp", "ntp", "audit", "alert", "clock",
		"local0", "local1", "local2", "local3", "local4", "local5",
		"local6", "local7"};
	static constexpr std::string_view severities[] = {
		"emerg", "alert", "crit", "err", "warning", "notice", "info", "debug"};
	const auto& names = severity ? severities : facilities;
	const int max = severity
		? static_cast<int>(std::size(severities))
		: static_cast<int>(std::size(facilities));
	return value >= 0 && value < max
		? std::string(names[value]) : std::to_string(value);
}

void parseSyslogStructuredData(std::string_view text, nlohmann::json& result,
	size_t& offset) {
	while (offset < text.size() && text[offset] == '[') {
		const size_t close = text.find(']', offset + 1);
		if (close == std::string_view::npos) {
			throw std::invalid_argument(
				"parse_syslog: unterminated structured data");
		}
		const std::string_view element = text.substr(
			offset + 1, close - offset - 1);
		const size_t split = element.find(' ');
		const std::string id(element.substr(0, split));
		nlohmann::json fields = nlohmann::json::object();
		size_t pos = split == std::string_view::npos
			? element.size() : split + 1;
		while (pos < element.size()) {
			while (pos < element.size() && element[pos] == ' ') {
				++pos;
			}
			const size_t equals = element.find('=', pos);
			if (equals == std::string_view::npos) {
				break;
			}
			const std::string key(element.substr(pos, equals - pos));
			pos = equals + 1;
			if (pos >= element.size() || element[pos] != '"') {
				throw std::invalid_argument(
					"parse_syslog: structured data value is not quoted");
			}
			++pos;
			std::string value;
			while (pos < element.size() && element[pos] != '"') {
				if (element[pos] == '\\' && pos + 1 < element.size()) {
					value.push_back(element[++pos]);
				} else {
					value.push_back(element[pos]);
				}
				++pos;
			}
			if (pos >= element.size()) {
				throw std::invalid_argument(
					"parse_syslog: unterminated structured data value");
			}
			++pos;
			fields[key] = std::move(value);
		}
		result[id] = std::move(fields);
		offset = close + 1;
	}
	while (offset < text.size() && text[offset] == ' ') {
		++offset;
	}
}

nlohmann::json parseSyslogText(std::string_view input) {
	static const std::regex rfc5424(
		R"(^<([0-9]+)>([0-9]+) ([^ ]+) ([^ ]+) ([^ ]+) ([^ ]+) ([^ ]+) (.*)$)");
	static const std::regex rfc3164(
		R"(^<([0-9]+)>([A-Z][a-z]{2} +[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2}) ([^ ]+) ([^: ]+)(?::)? (.*)$)");
	std::match_results<std::string_view::const_iterator> match;
	nlohmann::json result = nlohmann::json::object();
	if (std::regex_match(input.begin(), input.end(), match, rfc5424)) {
		const int priority = std::stoi(std::string(match[1].first, match[1].second));
		result["facility"] = syslogPriorityName(priority / 8, false);
		result["severity"] = syslogPriorityName(priority % 8, true);
		result["version"] = std::stoi(std::string(match[2].first, match[2].second));
		result["timestamp"] = std::string(match[3].first, match[3].second);
		auto putOptional = [&](const char* key, size_t index) {
			const std::string value(match[index].first, match[index].second);
			if (value != "-") {
				result[key] = value;
			}
		};
		putOptional("hostname", 4);
		putOptional("appname", 5);
		putOptional("procid", 6);
		putOptional("msgid", 7);
		const std::string_view rest(match[8].first, match[8].second);
		size_t offset = 0;
		if (rest == "-") {
			result["message"] = "";
		} else {
			parseSyslogStructuredData(rest, result, offset);
			result["message"] = std::string(rest.substr(offset));
		}
		return result;
	}
	if (std::regex_match(input.begin(), input.end(), match, rfc3164)) {
		const int priority = std::stoi(std::string(match[1].first, match[1].second));
		result["facility"] = syslogPriorityName(priority / 8, false);
		result["severity"] = syslogPriorityName(priority % 8, true);
		result["timestamp"] = std::string(match[2].first, match[2].second);
		result["hostname"] = std::string(match[3].first, match[3].second);
		const std::string tag(match[4].first, match[4].second);
		const size_t open = tag.find('[');
		if (open == std::string::npos) {
			result["appname"] = tag;
		} else {
			result["appname"] = tag.substr(0, open);
			const size_t close = tag.find(']', open + 1);
			if (close != std::string::npos) {
				result["procid"] = tag.substr(open + 1, close - open - 1);
			}
		}
		result["message"] = std::string(match[5].first, match[5].second);
		return result;
	}
	throw std::invalid_argument(
		"parse_syslog: unable to parse input as valid syslog message");
}

enum class Op : uint8_t {
	Literal,     // a: constant
	Path,        // a: path
	Exists,      // a: path
	EqConst,     // a: top-level path, b: constant (`.field == literal`)
	NeConst,     // a: top-level path, b: constant (`.field != literal`)
	Not,         // a: operand
	Eq, Ne, Lt, Le, Gt, Ge,
	And, Or, Coalesce,
	Merge,
	Add, Sub, Mul, Div,
	Call,        // fn; arguments in lists[first, first + count)
	ObjectLiteral, // lists[first + 2 * i]: key, lists[first + 2 * i + 1]: value
	ArrayLiteral,  // values in lists[first, first + count)
	AssignCapture, // a: capture index, b: value
	Local,       // a: local index, b: path index for an optional suffix
	Del,         // a: top-level path
	Assign,      // a: path, b: value
	AssignLocal, // a: local index, b: value
	MergeAssign, // a: path or NONE for the event root, b: object value
	AssignRootValue, // b: object value replacing the event root
	Rename,      // a: destination path, b: source path (`.a = del(.b)`)
	AssignRoot,  // lists[first, first + 2 * count): {key constant, value} pairs
	If,          // a: predicate, b: consequent, c: alternative or NONE
	Block,       // statements in lists[first, first + count)
	Abort,
};

enum class StaticType : uint8_t { Unknown, Boolean, Other };

enum class Fn : uint8_t {
	Exists, Del,
	ToInt, ToFloat, ToBool, ToString,
	Int, Float, Bool, String,
	IsNull, IsString, IsInteger, IsFloat, IsBoolean,
	Downcase, Upcase,
	Contains, StartsWith, EndsWith,
	Length, Strlen, StripWhitespace, Slice, Truncate,
	IsArray, IsObject, IsNullish, IsEmpty, Object, Array,
	Get, Includes, Find,
	Abs, Ceil, Floor, Round, Mod, ParseInt,
	ParseJson, ParseKeyValue,
	EncodeJson, MergeFunction, Replace, Split, Join,
	Keys, Values, Push, Append, Compact, Flatten,
	ParseRegex, ParseSyslog,
};

constexpr size_t MAX_FUNCTION_ARGS = 8;

struct FunctionDef {
	std::string_view name;
	Fn fn;
	uint8_t required;
	uint8_t arity;
	std::array<std::string_view, MAX_FUNCTION_ARGS> params;
	StaticType type;
};

constexpr FunctionDef FUNCTIONS[] = {
	{"exists", Fn::Exists, 1, 1, {"field"}, StaticType::Boolean},
	{"del", Fn::Del, 1, 1, {"target"}, StaticType::Unknown},
	{"to_int", Fn::ToInt, 1, 1, {"value"}, StaticType::Other},
	{"to_float", Fn::ToFloat, 1, 1, {"value"}, StaticType::Other},
	{"to_bool", Fn::ToBool, 1, 1, {"value"}, StaticType::Boolean},
	{"to_string", Fn::ToString, 1, 1, {"value"}, StaticType::Other},
	{"int", Fn::Int, 1, 1, {"value"}, StaticType::Other},
	{"float", Fn::Float, 1, 1, {"value"}, StaticType::Other},
	{"bool", Fn::Bool, 1, 1, {"value"}, StaticType::Boolean},
	{"string", Fn::String, 1, 1, {"value"}, StaticType::Other},
	{"is_null", Fn::IsNull, 1, 1, {"value"}, StaticType::Boolean},
	{"is_string", Fn::IsString, 1, 1, {"value"}, StaticType::Boolean},
	{"is_integer", Fn::IsInteger, 1, 1, {"value"}, StaticType::Boolean},
	{"is_float", Fn::IsFloat, 1, 1, {"value"}, StaticType::Boolean},
	{"is_boolean", Fn::IsBoolean, 1, 1, {"value"}, StaticType::Boolean},
	{"downcase", Fn::Downcase, 1, 1, {"value"}, StaticType::Other},
	{"upcase", Fn::Upcase, 1, 1, {"value"}, StaticType::Other},
	{"contains", Fn::Contains, 2, 3,
		{"value", "substring", "case_sensitive"}, StaticType::Boolean},
	{"starts_with", Fn::StartsWith, 2, 3,
		{"value", "substring", "case_sensitive"}, StaticType::Boolean},
	{"ends_with", Fn::EndsWith, 2, 3,
		{"value", "substring", "case_sensitive"}, StaticType::Boolean},
	{"length", Fn::Length, 1, 1, {"value"}, StaticType::Other},
	{"strlen", Fn::Strlen, 1, 1, {"value"}, StaticType::Other},
	{"strip_whitespace", Fn::StripWhitespace, 1, 1,
		{"value"}, StaticType::Other},
	{"slice", Fn::Slice, 2, 3,
		{"value", "start", "end"}, StaticType::Other},
	{"truncate", Fn::Truncate, 2, 3,
		{"value", "limit", "suffix"}, StaticType::Other},
	{"is_array", Fn::IsArray, 1, 1, {"value"}, StaticType::Boolean},
	{"is_object", Fn::IsObject, 1, 1, {"value"}, StaticType::Boolean},
	{"is_nullish", Fn::IsNullish, 1, 1, {"value"}, StaticType::Boolean},
	{"is_empty", Fn::IsEmpty, 1, 1, {"value"}, StaticType::Boolean},
	{"object", Fn::Object, 1, 1, {"value"}, StaticType::Other},
	{"array", Fn::Array, 1, 1, {"value"}, StaticType::Other},
	{"get", Fn::Get, 2, 2, {"value", "path"}, StaticType::Other},
	{"includes", Fn::Includes, 2, 2, {"value", "item"}, StaticType::Boolean},
	{"find", Fn::Find, 2, 3,
		{"value", "pattern", "from"}, StaticType::Other},
	{"abs", Fn::Abs, 1, 1, {"value"}, StaticType::Other},
	{"ceil", Fn::Ceil, 1, 2, {"value", "precision"}, StaticType::Other},
	{"floor", Fn::Floor, 1, 2, {"value", "precision"}, StaticType::Other},
	{"round", Fn::Round, 1, 2, {"value", "precision"}, StaticType::Other},
	{"mod", Fn::Mod, 2, 2, {"value", "modulus"}, StaticType::Other},
	{"parse_int", Fn::ParseInt, 1, 2,
		{"value", "base"}, StaticType::Other},
	{"parse_json", Fn::ParseJson, 1, 1, {"value"}, StaticType::Other},
	{"parse_key_value", Fn::ParseKeyValue, 1, 5,
		{"value", "key_value_delimiter", "field_delimiter", "whitespace",
			"accept_standalone_key"}, StaticType::Other},
	{"encode_json", Fn::EncodeJson, 1, 1, {"value"}, StaticType::Other},
	{"merge", Fn::MergeFunction, 2, 3,
		{"to", "from", "deep"}, StaticType::Other},
	{"replace", Fn::Replace, 3, 4,
		{"value", "pattern", "with", "count"}, StaticType::Other},
	{"split", Fn::Split, 2, 3,
		{"value", "pattern", "limit"}, StaticType::Other},
	{"join", Fn::Join, 1, 2, {"value", "separator"}, StaticType::Other},
	{"keys", Fn::Keys, 1, 1, {"value"}, StaticType::Other},
	{"values", Fn::Values, 1, 1, {"value"}, StaticType::Other},
	{"push", Fn::Push, 2, 2, {"value", "item"}, StaticType::Other},
	{"append", Fn::Append, 2, 2, {"value", "items"}, StaticType::Other},
	{"compact", Fn::Compact, 1, 7,
		{"value", "recursive", "null", "string", "object",
			"array", "nullish"}, StaticType::Other},
	{"flatten", Fn::Flatten, 1, 3,
		{"value", "separator", "except"}, StaticType::Other},
	{"parse_regex", Fn::ParseRegex, 2, 3,
		{"value", "pattern", "numeric_groups"}, StaticType::Other},
	{"parse_syslog", Fn::ParseSyslog, 1, 1,
		{"value"}, StaticType::Other},
};

const FunctionDef* findFunction(std::string_view name) noexcept {
	for (const auto& candidate : FUNCTIONS) {
		if (candidate.name == name) {
			return &candidate;
		}
	}
	return nullptr;
}

struct Node {
	Op op = Op::Literal;
	Fn fn = Fn::Exists;
	StaticType type = StaticType::Unknown;
	uint16_t height = 1;
	uint32_t a = NONE;
	uint32_t b = NONE;
	uint32_t c = NONE;
	uint32_t first = 0;
	uint32_t count = 0;
};

struct PathSegment {
	std::string name;
	size_t position = 0;
	bool is_index = false;

	static PathSegment field(std::string value) {
		PathSegment segment;
		segment.name = std::move(value);
		return segment;
	}

	static PathSegment index(size_t value) {
		PathSegment segment;
		segment.position = value;
		segment.is_index = true;
		return segment;
	}
};

struct PathRef {
	PathRef(std::vector<PathSegment> parts)
		: segments(std::move(parts)),
		  key(segments.empty() ? std::string_view() :
			std::string_view(segments.front().name)) {}
	PathRef(PathRef&& other) noexcept
		: segments(std::move(other.segments)), key(), hint(other.hint) {
		rebindKey();
	}
	PathRef& operator=(PathRef&& other) noexcept {
		segments = std::move(other.segments);
		hint = other.hint;
		rebindKey();
		return *this;
	}
	PathRef(const PathRef&) = delete;

	std::vector<PathSegment> segments;
	// The top-level field name, segments[0]. Moving a PathRef moves the
	// vector's buffer, not the strings in it, so the view stays valid.
	std::string_view key;
	// Index where the top-level field was last found. Records from one source
	// usually share a layout, so this turns the lookup into a single compare.
	mutable uint8_t hint = 0;

	bool has_index() const noexcept {
		return std::any_of(segments.begin(), segments.end(),
			[](const PathSegment& segment) { return segment.is_index; });
	}

private:
	void rebindKey() noexcept {
		key = segments.empty() ? std::string_view() :
			std::string_view(segments.front().name);
	}
};

// Field names and short values are compared constantly; doing it inline
// avoids a library call per comparison.
__attribute__((always_inline)) inline bool sameBytes(
	std::string_view left, std::string_view right) noexcept {
	const size_t size = left.size();
	if (size != right.size()) {
		return false;
	}
	const char* a = left.data();
	const char* b = right.data();
	auto word = [](const char* p) {
		uint64_t value;
		std::memcpy(&value, p, sizeof(value));
		return value;
	};
	auto half = [](const char* p) {
		uint32_t value;
		std::memcpy(&value, p, sizeof(value));
		return value;
	};
	if (size >= 8) {
		for (size_t i = 0; i + 8 <= size; i += 8) {
			if (word(a + i) != word(b + i)) {
				return false;
			}
		}
		return word(a + size - 8) == word(b + size - 8);
	}
	if (size >= 4) {
		return half(a) == half(b) && half(a + size - 4) == half(b + size - 4);
	}
	for (size_t i = 0; i < size; ++i) {
		if (a[i] != b[i]) {
			return false;
		}
	}
	return true;
}

} // namespace

struct Program::Impl {
	struct CaptureTarget {
		uint32_t index = NONE;
		bool local = false;
	};
	struct Capture {
		CaptureTarget value;
		CaptureTarget error;
	};

	std::vector<Node> nodes;
	std::vector<uint32_t> lists;
	std::vector<Value> constants;
	std::vector<PathRef> paths;
	std::vector<std::string> locals;
	std::vector<Capture> captures;
	// Backing storage for constants and object keys; element addresses are
	// stable, and views into it are handed out to records.
	std::deque<std::string> strings;
	uint32_t root = NONE;
	bool read_only = false;
	mutable const char* error = nullptr;
	mutable std::string error_storage;

	uint16_t heightOf(uint32_t index) const {
		return index == NONE ? 0 : nodes[index].height;
	}

	uint32_t add(Node node, uint16_t child_height) {
		if (child_height >= MAX_DEPTH) {
			throw CompileError("VRL error: expression is nested too deeply");
		}
		node.height = static_cast<uint16_t>(child_height + 1);
		nodes.push_back(node);
		return static_cast<uint32_t>(nodes.size() - 1);
	}

	std::string_view intern(std::string value) {
		strings.push_back(std::move(value));
		return strings.back();
	}

	uint32_t constant(Value value) {
		constants.push_back(value);
		return static_cast<uint32_t>(constants.size() - 1);
	}

	uint32_t literal(Value value) {
		if (isNumber(value)) {
			std::string wire(sizeof(uint64_t), '\0');
			encodeBigEndian(value.kind == Kind::Integer
				? static_cast<uint64_t>(value.integer)
				: floatBits(value.real), wire.data());
			value.bytes = intern(std::move(wire));
		}
		Node node;
		node.op = Op::Literal;
		node.a = constant(value);
		node.type = value.kind == Kind::Boolean
			? StaticType::Boolean : StaticType::Other;
		return add(node, 0);
	}

	uint32_t literalString(std::string value) {
		return literal(Value::ofBytes(intern(std::move(value))));
	}

	uint32_t path(std::vector<PathSegment> segments) {
		paths.emplace_back(std::move(segments));
		return static_cast<uint32_t>(paths.size() - 1);
	}

	uint32_t declareLocal(std::string name) {
		for (size_t i = 0; i < locals.size(); ++i) {
			if (locals[i] == name) {
				return static_cast<uint32_t>(i);
			}
		}
		locals.push_back(std::move(name));
		return static_cast<uint32_t>(locals.size() - 1);
	}

	uint32_t localIndex(std::string_view name) const {
		for (size_t i = 0; i < locals.size(); ++i) {
			if (locals[i] == name) {
				return static_cast<uint32_t>(i);
			}
		}
		return NONE;
	}

	uint32_t localPath(std::string_view name,
		std::vector<PathSegment> suffix) {
		const auto local = localIndex(name);
		if (local == NONE) {
			throw CompileError(fmt::format(
				"local variable '{}' is not defined", name));
		}
		Node node;
		node.op = Op::Local;
		node.a = local;
		node.b = path(std::move(suffix));
		node.type = StaticType::Other;
		return add(node, 0);
	}

	uint32_t localValue(std::string_view name) {
		return localPath(name, {});
	}

	uint32_t assignLocal(uint32_t local, uint32_t value) {
		Node node;
		node.op = Op::AssignLocal;
		node.a = local;
		node.b = value;
		node.type = nodes[value].type;
		return add(node, heightOf(value));
	}

	uint32_t capture(CaptureTarget value, CaptureTarget error,
		uint32_t expression) {
		captures.push_back({value, error});
		Node node;
		node.op = Op::AssignCapture;
		node.a = static_cast<uint32_t>(captures.size() - 1);
		node.b = expression;
		node.type = nodes[expression].type;
		return add(node, heightOf(expression));
	}

	uint32_t pathValue(uint32_t path_index) {
		Node node;
		node.op = Op::Path;
		node.a = path_index;
		return add(node, 0);
	}

	uint32_t negate(uint32_t operand) {
		Node node;
		node.op = Op::Not;
		node.a = operand;
		node.type = StaticType::Boolean;
		return add(node, heightOf(operand));
	}

	// The path of a node that reads a top-level field, or NONE.
	uint32_t topLevelPath(uint32_t index) const {
		const Node& node = nodes[index];
		return node.op == Op::Path && paths[node.a].segments.size() == 1
			? node.a : NONE;
	}

	uint32_t binary(Op op, uint32_t left, uint32_t right) {
		Node node;
		if (op == Op::Eq || op == Op::Ne) {
			// Comparing a field with a literal is by far the most common
			// predicate; it gets a node that needs no intermediate values.
			uint32_t field = topLevelPath(left);
			uint32_t literal = right;
			if (field == NONE) {
				field = topLevelPath(right);
				literal = left;
			}
			if (field != NONE && nodes[literal].op == Op::Literal) {
				node.op = op == Op::Eq ? Op::EqConst : Op::NeConst;
				node.a = field;
				node.b = nodes[literal].a;
				node.type = StaticType::Boolean;
				return add(node, 0);
			}
		}
		node.op = op;
		node.a = left;
		node.b = right;
		const auto left_type = nodes[left].type;
		const auto right_type = nodes[right].type;
		switch (op) {
			case Op::Eq: case Op::Ne: case Op::Lt: case Op::Le:
			case Op::Gt: case Op::Ge: case Op::And:
				node.type = StaticType::Boolean;
				break;
			case Op::Or: case Op::Coalesce:
				node.type = left_type == right_type
					? left_type : StaticType::Unknown;
				break;
			default:
				node.type = StaticType::Other;
		}
		return add(node, std::max(heightOf(left), heightOf(right)));
	}

	uint32_t exists(uint32_t path_index) {
		Node node;
		node.op = Op::Exists;
		node.a = path_index;
		node.type = StaticType::Boolean;
		return add(node, 0);
	}

	uint32_t del(uint32_t path_index) {
		Node node;
		node.op = Op::Del;
		node.a = path_index;
		return add(node, 0);
	}
};

namespace {

[[noreturn]] void failAt(std::string_view source, size_t offset,
	const std::string& message) {
	size_t line = 1;
	size_t column = 1;
	for (size_t i = 0; i < offset && i < source.size(); ++i) {
		if (source[i] == '\n') {
			++line;
			column = 1;
		} else {
			++column;
		}
	}
	throw CompileError(fmt::format(
		"VRL error at line {}, column {}: {}", line, column, message));
}

enum class Tok : uint8_t {
	End, Newline, Semicolon,
	Path, LocalPath, String, Integer, Float, Identifier, Call,
	True, False, Null, If, Else, Abort,
	LParen, RParen, LBrace, RBrace, LBracket, RBracket,
	Comma, Colon, Bang, Assign,
	Eq, Ne, Lt, Le, Gt, Ge, And, Or, Coalesce,
	Plus, Minus, Star, Slash, Pipe, PipeAssign,
};

struct Token {
	Tok type = Tok::End;
	size_t offset = 0;
	std::string text;
	std::vector<PathSegment> segments;
	uint64_t magnitude = 0;
	double real = 0.0;
};

class Lexer {
public:
	explicit Lexer(std::string_view source) : _source(source) {}

	std::vector<Token> run() {
		std::vector<Token> tokens;
		while (_pos < _source.size()) {
			const char c = _source[_pos];
			if (c == ' ' || c == '\t' || c == '\r') {
				++_pos;
				continue;
			}
			if (c == '#') {
				while (_pos < _source.size() && _source[_pos] != '\n') {
					++_pos;
				}
				continue;
			}
			Token token;
			token.offset = _pos;
			if (c == '\n') {
				token.type = Tok::Newline;
				++_pos;
			} else if (c == '.') {
				path(token);
			} else if (c == '"') {
				token.type = Tok::String;
				token.text = quoted();
			} else if (isDigit(c)) {
				number(token);
			} else if ((c == 's' || c == 'r' || c == 't') && peek(1) == '\'') {
				if (c == 't') {
					fail("timestamp literals are not supported");
				}
				++_pos;
				token.type = Tok::String;
				token.text = raw();
			} else if (isIdentifierStart(c)) {
				identifier(token);
			} else {
				punctuation(token);
			}
			tokens.push_back(std::move(token));
		}
		Token end;
		end.offset = _source.size();
		tokens.push_back(std::move(end));
		return tokens;
	}

private:
	std::string_view _source;
	size_t _pos = 0;

	static bool isDigit(char c) noexcept { return c >= '0' && c <= '9'; }
	static bool isIdentifierStart(char c) noexcept {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
	}
	static bool isIdentifierChar(char c) noexcept {
		return isIdentifierStart(c) || isDigit(c);
	}
	static bool isFieldChar(char c) noexcept {
		return isIdentifierChar(c) || c == '@';
	}

	char peek(size_t ahead = 0) const noexcept {
		return _pos + ahead < _source.size() ? _source[_pos + ahead] : '\0';
	}

	[[noreturn]] void fail(const std::string& message) const {
		failAt(_source, _pos, message);
	}

	void path(Token& token) {
		token.type = Tok::Path;
		pathSuffix(token);
		if (token.segments.empty()) {
			++_pos;
		}
	}

	void pathSuffix(Token& token) {
		bool parsed_segment = false;
		for (const auto& segment : token.segments) {
			if (!segment.is_index) {
				parsed_segment = true;
			}
		}
		for (;;) {
			if (peek() == '.' &&
				(isFieldChar(peek(1)) || peek(1) == '"')) {
				++_pos;
				if (peek() == '"') {
					auto segment = quoted();
					if (segment.empty()) {
						fail("path segments must not be empty");
					}
					token.segments.push_back(
						PathSegment::field(std::move(segment)));
				} else {
					const size_t start = _pos;
					while (isFieldChar(peek())) {
						++_pos;
					}
					token.segments.push_back(PathSegment::field(
						std::string(_source.substr(start, _pos - start))));
				}
				parsed_segment = true;
			}
			while (peek() == '[') {
				if (!parsed_segment) {
					fail("array indexes require a field path");
				}
				++_pos;
				if (!isDigit(peek())) {
					fail("array indexes must be non-negative integers");
				}
				const size_t start = _pos;
				size_t index = 0;
				while (isDigit(peek())) {
					const size_t digit = static_cast<size_t>(peek() - '0');
					if (index > (std::numeric_limits<size_t>::max() -
						digit) / 10) {
						fail("array index is too large");
					}
					index = index * 10 + digit;
					++_pos;
				}
				if (_pos == start || peek() != ']') {
					fail("array index must be followed by ']'");
				}
				++_pos;
				token.segments.push_back(PathSegment::index(index));
			}
			if (!(peek() == '.' &&
				(isFieldChar(peek(1)) || peek(1) == '"'))) {
				break;
			}
		}
	}

	std::string quoted() {
		std::string result;
		++_pos;
		for (;;) {
			if (_pos >= _source.size()) {
				fail("unterminated string literal");
			}
			const char c = _source[_pos++];
			if (c == '"') {
				return result;
			}
			if (c == '{' && peek() == '{') {
				--_pos;
				fail("string templates are not supported; write a literal "
					"brace as \\{");
			}
			if (c != '\\') {
				result.push_back(c);
				continue;
			}
			if (_pos >= _source.size()) {
				fail("unterminated string literal");
			}
			switch (_source[_pos++]) {
				case 'n': result.push_back('\n'); break;
				case 'r': result.push_back('\r'); break;
				case 't': result.push_back('\t'); break;
				case '0': result.push_back('\0'); break;
				case '"': result.push_back('"'); break;
				case '\'': result.push_back('\''); break;
				case '\\': result.push_back('\\'); break;
				case '{': result.push_back('{'); break;
				default:
					--_pos;
					fail("invalid escape sequence in string literal");
			}
		}
	}

	std::string raw() {
		std::string result;
		++_pos;
		for (;;) {
			if (_pos >= _source.size()) {
				fail("unterminated raw string literal");
			}
			const char c = _source[_pos++];
			if (c == '\'') {
				return result;
			}
			if (c == '\\' && peek() == '\'') {
				result.push_back('\'');
				++_pos;
				continue;
			}
			result.push_back(c);
		}
	}

	void digits(std::string& text) {
		while (isDigit(peek()) || peek() == '_') {
			if (peek() != '_') {
				text.push_back(peek());
			}
			++_pos;
		}
	}

	void number(Token& token) {
		std::string text;
		digits(text);
		bool is_float = false;
		if (peek() == '.' && isDigit(peek(1))) {
			is_float = true;
			text.push_back('.');
			++_pos;
			digits(text);
			const bool signed_exponent =
				(peek(1) == '+' || peek(1) == '-') && isDigit(peek(2));
			if ((peek() == 'e' || peek() == 'E') &&
				(isDigit(peek(1)) || signed_exponent)) {
				text.push_back('e');
				++_pos;
				if (signed_exponent) {
					text.push_back(peek());
					++_pos;
				}
				digits(text);
			}
		}
		const char* begin = text.data();
		const char* end = begin + text.size();
		if (is_float) {
			token.type = Tok::Float;
			auto [parsed, error] = std::from_chars(begin, end, token.real);
			if (error != std::errc() || parsed != end) {
				failAt(_source, token.offset, "invalid float literal");
			}
			return;
		}
		token.type = Tok::Integer;
		auto [parsed, error] = std::from_chars(begin, end, token.magnitude);
		if (error != std::errc() || parsed != end) {
			failAt(_source, token.offset, "integer literal is out of range");
		}
	}

	void identifier(Token& token) {
		const size_t start = _pos;
		while (isIdentifierChar(peek())) {
			++_pos;
		}
		token.text = std::string(_source.substr(start, _pos - start));
		if (token.text == "true") {
			token.type = Tok::True;
		} else if (token.text == "false") {
			token.type = Tok::False;
		} else if (token.text == "null") {
			token.type = Tok::Null;
		} else if (token.text == "if") {
			token.type = Tok::If;
		} else if (token.text == "else") {
			token.type = Tok::Else;
		} else if (token.text == "abort") {
			token.type = Tok::Abort;
		} else if (peek() == '(' || (peek() == '!' && peek(1) == '(')) {
			token.type = Tok::Call;
			} else if (peek() == '.' || peek() == '[') {
				token.type = Tok::LocalPath;
				token.segments.push_back(PathSegment::field(token.text));
				pathSuffix(token);
		} else {
			token.type = Tok::Identifier;
		}
	}

	void punctuation(Token& token) {
		const char c = _source[_pos];
		const char following = peek(1);
		auto one = [&](Tok type) {
			token.type = type;
			++_pos;
		};
		auto two = [&](Tok type) {
			token.type = type;
			_pos += 2;
		};
		switch (c) {
			case '=': following == '=' ? two(Tok::Eq) : one(Tok::Assign); return;
			case '!': following == '=' ? two(Tok::Ne) : one(Tok::Bang); return;
			case '<': following == '=' ? two(Tok::Le) : one(Tok::Lt); return;
			case '>': following == '=' ? two(Tok::Ge) : one(Tok::Gt); return;
			case '&':
				if (following != '&') {
					fail("unexpected '&'");
				}
				two(Tok::And);
				return;
			case '|':
				if (following == '|') {
					two(Tok::Or);
				} else if (following == '=') {
					two(Tok::PipeAssign);
				} else {
					one(Tok::Pipe);
				}
				return;
			case '?':
				if (following != '?') {
					fail("unexpected '?'");
				}
				two(Tok::Coalesce);
				return;
			case '+': one(Tok::Plus); return;
			case '-': one(Tok::Minus); return;
			case '*': one(Tok::Star); return;
			case '/': one(Tok::Slash); return;
			case '(': one(Tok::LParen); return;
			case ')': one(Tok::RParen); return;
			case '{': one(Tok::LBrace); return;
			case '}': one(Tok::RBrace); return;
			case ',': one(Tok::Comma); return;
			case ':': one(Tok::Colon); return;
			case ';': one(Tok::Semicolon); return;
			case '[': one(Tok::LBracket); return;
			case ']': one(Tok::RBracket); return;
			case '%': fail("metadata paths are not supported");
			default:
				fail(fmt::format("unexpected character '{}'", c));
		}
	}
};

class Parser {
public:
	Parser(std::string_view source, Program::Impl& out)
		: _source(source), _tokens(Lexer(source).run()), _out(out) {}

	uint32_t program() {
		return statements(Tok::End);
	}

private:
	std::string_view _source;
	std::vector<Token> _tokens;
	Program::Impl& _out;
	size_t _pos = 0;
	uint16_t _depth = 0;

	struct DepthGuard {
		Parser& parser;
		explicit DepthGuard(Parser& p) : parser(p) {
			if (++parser._depth > MAX_DEPTH) {
				parser.fail(parser.peek(), "expression is nested too deeply");
			}
		}
		~DepthGuard() { --parser._depth; }
	};

	const Token& peek(size_t ahead = 0) const {
		return _tokens[std::min(_pos + ahead, _tokens.size() - 1)];
	}

	const Token& next() {
		const Token& token = _tokens[_pos];
		if (_pos + 1 < _tokens.size()) {
			++_pos;
		}
		return token;
	}

	bool accept(Tok type) {
		if (peek().type != type) {
			return false;
		}
		next();
		return true;
	}

	[[noreturn]] void fail(const Token& token, const std::string& message) const {
		failAt(_source, token.offset, message);
	}

	void expect(Tok type, const char* what) {
		if (!accept(type)) {
			fail(peek(), fmt::format("expected {}", what));
		}
	}

	void skipNewlines() {
		while (peek().type == Tok::Newline) {
			next();
		}
	}

	bool separator() {
		if (accept(Tok::Semicolon)) {
			skipNewlines();
			return true;
		}
		if (peek().type != Tok::Newline) {
			return false;
		}
		skipNewlines();
		return true;
	}

	uint32_t statements(Tok terminator) {
		std::vector<uint32_t> items;
		skipNewlines();
		while (peek().type != terminator) {
			items.push_back(expression());
			if (peek().type == terminator) {
				break;
			}
			if (!separator()) {
				fail(peek(), "expected the end of the expression");
			}
		}
		if (items.empty()) {
			fail(peek(), "expected an expression");
		}
		if (items.size() == 1) {
			return items.front();
		}
		Node node;
		node.op = Op::Block;
		node.first = static_cast<uint32_t>(_out.lists.size());
		node.count = static_cast<uint32_t>(items.size());
		node.type = _out.nodes[items.back()].type;
		uint16_t height = 0;
		for (auto item : items) {
			_out.lists.push_back(item);
			height = std::max(height, _out.heightOf(item));
		}
		return _out.add(node, height);
	}

	uint32_t block() {
		DepthGuard guard(*this);
		expect(Tok::LBrace, "'{'");
		const auto result = statements(Tok::RBrace);
		expect(Tok::RBrace, "'}'");
		return result;
	}

	// True when the '{' at the current position opens an object literal
	// rather than a block.
	bool atObject() const {
		size_t ahead = 1;
		while (peek(ahead).type == Tok::Newline) {
			++ahead;
		}
		return peek(ahead).type == Tok::RBrace ||
			(peek(ahead).type == Tok::String &&
				peek(ahead + 1).type == Tok::Colon);
	}

	uint32_t expression() {
		DepthGuard guard(*this);
		switch (peek().type) {
			case Tok::If:
				return conditional();
			case Tok::Abort: {
				next();
				if (peek().type == Tok::String) {
					next();
				}
				Node node;
				node.op = Op::Abort;
				return _out.add(node, 0);
			}
			case Tok::Path:
				if (peek(1).type == Tok::PipeAssign) {
					return mergeAssignment();
				}
				if (peek(1).type == Tok::Assign) {
					return assignment();
				}
				if (peek(1).type == Tok::Comma) {
					return captureAssignment();
				}
				break;
			case Tok::LocalPath:
				if (peek(1).type == Tok::Assign) {
					return assignment();
				}
				if (peek(1).type == Tok::Comma) {
					fail(peek(1), "error-capturing assignment "
						"(`local, err = ...`) is not supported");
				}
				break;
			case Tok::Identifier:
				if (peek(1).type == Tok::Assign) {
					return assignment();
				}
				if (peek(1).type == Tok::Comma) {
					return captureAssignment();
				}
				break;
			default:
				break;
		}
		return coalesce();
	}

	uint32_t conditional() {
		next();
		const auto predicate = coalesce();
		skipNewlines();
		const auto consequent = block();
		uint32_t alternative = NONE;
		if (accept(Tok::Else)) {
			skipNewlines();
			alternative = peek().type == Tok::If ? conditional() : block();
		}
		Node node;
		node.op = Op::If;
		node.a = predicate;
		node.b = consequent;
		node.c = alternative;
		return _out.add(node, std::max({_out.heightOf(predicate),
			_out.heightOf(consequent), _out.heightOf(alternative)}));
	}

	uint32_t assignment() {
		const Token target = next();
		next();
		skipNewlines();
		const bool local_assignment = target.type == Tok::Identifier;
		if (target.type == Tok::LocalPath) {
			fail(target, "assigning to a nested local path is not supported");
		}
		if (local_assignment) {
			const auto local = _out.declareLocal(target.text);
			const auto value = expression();
			return _out.assignLocal(local, value);
		}
		if (_out.read_only) {
			fail(target, "conditions cannot modify the event");
		}
		if (target.segments.empty()) {
			if (peek().type != Tok::LBrace || !atObject()) {
				fail(peek(), "only an object literal can be assigned to the "
					"event root");
			}
			const auto value = objectLiteral();
			Node node;
			node.op = Op::AssignRootValue;
			node.b = value;
			return _out.add(node, _out.heightOf(value));
		}

		const auto value = expression();
		const Node& produced = _out.nodes[value];
		Node node;
		node.a = _out.path(target.segments);
		if (produced.op == Op::Del &&
			target.segments.size() == 1 &&
			_out.paths[produced.a].segments.size() == 1) {
			node.op = Op::Rename;
			node.b = produced.a;
			return _out.add(node, 0);
		}
		node.op = Op::Assign;
		node.b = value;
		node.type = produced.type;
		return _out.add(node, _out.heightOf(value));
	}

	uint32_t captureAssignment() {
		const Token value_target = next();
		expect(Tok::Comma, "','");
		const Token error_target = next();
		if (error_target.type != Tok::Path &&
			error_target.type != Tok::Identifier) {
			fail(error_target, "error target must be a field or local variable");
		}
		expect(Tok::Assign, "'='");
		skipNewlines();
		Program::Impl::CaptureTarget value;
		if (value_target.type == Tok::Identifier) {
			value.local = true;
			value.index = _out.declareLocal(value_target.text);
		} else {
			if (value_target.segments.empty()) {
				fail(value_target, "error-capturing assignment needs a target");
			}
			value.index = _out.path(value_target.segments);
		}
		Program::Impl::CaptureTarget error;
		if (error_target.type == Tok::Identifier) {
			error.local = true;
			error.index = _out.declareLocal(error_target.text);
		} else {
			if (error_target.segments.empty()) {
				fail(error_target, "error target needs a field");
			}
			error.index = _out.path(error_target.segments);
		}
		return _out.capture(value, error, expression());
	}

	uint32_t mergeAssignment() {
		const Token target = next();
		next();
		skipNewlines();
		if (_out.read_only) {
			fail(target, "conditions cannot modify the event");
		}
		if (target.segments.size() > 1) {
			fail(target, "merging into nested paths is not supported");
		}
		const auto value = expression();
		Node node;
		node.op = Op::MergeAssign;
		node.a = target.segments.empty()
			? NONE : _out.path(target.segments);
		node.b = value;
		return _out.add(node, _out.heightOf(value));
	}

	uint32_t objectLiteral() {
		const Token& open = next();
		skipNewlines();
		std::vector<std::pair<std::string, uint32_t>> entries;
		if (peek().type != Tok::RBrace) {
			for (;;) {
				if (peek().type != Tok::String) {
					fail(peek(), "expected a string object key");
				}
				std::string key = next().text;
				if (key.empty()) {
					fail(peek(), "object keys must not be empty");
				}
				expect(Tok::Colon, "':'");
				const auto value = coalesce();
				entries.emplace_back(std::move(key), value);
				skipNewlines();
				if (!accept(Tok::Comma)) {
					break;
				}
				skipNewlines();
				if (peek().type == Tok::RBrace) {
					break;
				}
			}
		}
		expect(Tok::RBrace, "'}'");
		if (entries.size() > std::numeric_limits<uint32_t>::max() / 2) {
			fail(open, "object literal has too many fields");
		}
		Node node;
		node.op = Op::ObjectLiteral;
		node.first = static_cast<uint32_t>(_out.lists.size());
		node.count = static_cast<uint32_t>(entries.size());
		uint16_t height = 0;
		for (auto& [key, value] : entries) {
			_out.lists.push_back(_out.constant(
				Value::ofBytes(_out.intern(std::move(key)))));
			_out.lists.push_back(value);
			height = std::max(height, _out.heightOf(value));
		}
		return _out.add(node, height);
	}

	uint32_t arrayLiteral() {
		const Token& open = next();
		skipNewlines();
		std::vector<uint32_t> values;
		if (peek().type != Tok::RBracket) {
			for (;;) {
				values.push_back(coalesce());
				skipNewlines();
				if (!accept(Tok::Comma)) {
					break;
				}
				skipNewlines();
				if (peek().type == Tok::RBracket) {
					break;
				}
			}
		}
		expect(Tok::RBracket, "']'");
		if (values.size() > std::numeric_limits<uint32_t>::max()) {
			fail(open, "array literal has too many elements");
		}
		Node node;
		node.op = Op::ArrayLiteral;
		node.first = static_cast<uint32_t>(_out.lists.size());
		node.count = static_cast<uint32_t>(values.size());
		uint16_t height = 0;
		for (const auto value : values) {
			_out.lists.push_back(value);
			height = std::max(height, _out.heightOf(value));
		}
		return _out.add(node, height);
	}

	uint32_t rootObject() {
		const Token& open = next();
		skipNewlines();
		std::vector<std::pair<std::string, uint32_t>> entries;
		while (peek().type != Tok::RBrace) {
			if (peek().type != Tok::String) {
				fail(peek(), "expected a string object key");
			}
			std::string key = next().text;
			if (key.empty()) {
				fail(peek(), "object keys must not be empty");
			}
			expect(Tok::Colon, "':'");
			const auto value = coalesce();
			auto existing = std::find_if(entries.begin(), entries.end(),
				[&](const auto& entry) { return entry.first == key; });
			if (existing != entries.end()) {
				existing->second = value;
			} else {
				entries.emplace_back(std::move(key), value);
			}
			skipNewlines();
			if (!accept(Tok::Comma)) {
				break;
			}
			skipNewlines();
		}
		expect(Tok::RBrace, "'}'");
		if (entries.size() > MAX_FIELDS_PER_LOG) {
			fail(open, fmt::format(
				"an event can hold at most {} fields", MAX_FIELDS_PER_LOG));
		}
		Node node;
		node.op = Op::AssignRoot;
		node.first = static_cast<uint32_t>(_out.lists.size());
		node.count = static_cast<uint32_t>(entries.size());
		uint16_t height = 0;
		for (auto& [key, value] : entries) {
			_out.lists.push_back(_out.constant(
				Value::ofBytes(_out.intern(std::move(key)))));
			_out.lists.push_back(value);
			height = std::max(height, _out.heightOf(value));
		}
		return _out.add(node, height);
	}

	template <typename Next, typename Match>
	uint32_t leftAssociative(Next operand, Match match) {
		auto left = operand();
		for (;;) {
			Op op;
			if (!match(peek().type, op)) {
				return left;
			}
			next();
			skipNewlines();
			left = _out.binary(op, left, operand());
		}
	}

	uint32_t coalesce() {
		return leftAssociative([this] { return merge(); },
			[](Tok type, Op& op) {
				op = Op::Coalesce;
				return type == Tok::Coalesce;
			});
	}

	uint32_t merge() {
		return leftAssociative([this] { return logical(); },
			[](Tok type, Op& op) {
				if (type == Tok::Pipe) {
					op = Op::Merge;
					return true;
				}
				return false;
			});
	}

	// `&&` and `||` share one precedence level in VRL and associate left.
	uint32_t logical() {
		return leftAssociative([this] { return equality(); },
			[](Tok type, Op& op) {
				op = type == Tok::And ? Op::And : Op::Or;
				return type == Tok::And || type == Tok::Or;
			});
	}

	uint32_t equality() {
		return leftAssociative([this] { return comparison(); },
			[](Tok type, Op& op) {
				op = type == Tok::Eq ? Op::Eq : Op::Ne;
				return type == Tok::Eq || type == Tok::Ne;
			});
	}

	uint32_t comparison() {
		return leftAssociative([this] { return additive(); },
			[](Tok type, Op& op) {
				switch (type) {
					case Tok::Lt: op = Op::Lt; return true;
					case Tok::Le: op = Op::Le; return true;
					case Tok::Gt: op = Op::Gt; return true;
					case Tok::Ge: op = Op::Ge; return true;
					default: return false;
				}
			});
	}

	uint32_t additive() {
		return leftAssociative([this] { return multiplicative(); },
			[](Tok type, Op& op) {
				op = type == Tok::Plus ? Op::Add : Op::Sub;
				return type == Tok::Plus || type == Tok::Minus;
			});
	}

	uint32_t multiplicative() {
		return leftAssociative([this] { return unary(); },
			[](Tok type, Op& op) {
				op = type == Tok::Star ? Op::Mul : Op::Div;
				return type == Tok::Star || type == Tok::Slash;
			});
	}

	uint32_t unary() {
		DepthGuard guard(*this);
		if (accept(Tok::Bang)) {
			return _out.negate(unary());
		}
		return term();
	}

	uint32_t integerLiteral(const Token& token, bool negative) {
		const uint64_t limit =
			static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
		if (token.magnitude > limit + (negative ? 1 : 0)) {
			fail(token, "integer literal is out of range");
		}
		const auto value = negative
			? static_cast<int64_t>(0 - token.magnitude)
			: static_cast<int64_t>(token.magnitude);
		return _out.literal(Value::ofInteger(value));
	}

	uint32_t term() {
		const Token& token = peek();
		switch (token.type) {
			case Tok::String:
				return _out.literalString(next().text);
			case Tok::Integer:
				return integerLiteral(next(), false);
			case Tok::Float:
				return _out.literal(Value::ofFloat(next().real));
			case Tok::Minus: {
				next();
				if (peek().type == Tok::Integer) {
					return integerLiteral(next(), true);
				}
				if (peek().type == Tok::Float) {
					return _out.literal(Value::ofFloat(-next().real));
				}
				fail(token, "unary minus is only supported on numeric literals");
			}
			case Tok::True:
				next();
				return _out.literal(Value::ofBoolean(true));
			case Tok::False:
				next();
				return _out.literal(Value::ofBoolean(false));
			case Tok::Null:
				next();
				return _out.literal(Value());
			case Tok::LParen: {
				next();
				skipNewlines();
				const auto inner = expression();
				skipNewlines();
				expect(Tok::RParen, "')'");
				return inner;
			}
			case Tok::LBrace:
				if (atObject()) {
					return objectLiteral();
				}
				return block();
			case Tok::LBracket:
				return arrayLiteral();
			case Tok::Path:
				if (token.segments.empty()) {
					fail(token, "reading the whole event (`.`) is not supported");
				}
				return _out.pathValue(_out.path(next().segments));
			case Tok::LocalPath: {
				const auto local = next();
				return _out.localPath(local.segments.front().name,
					std::vector<PathSegment>(
						local.segments.begin() + 1,
						local.segments.end()));
			}
			case Tok::Call:
				return call();
			case Tok::Identifier:
				return _out.localValue(next().text);
			default:
				fail(token, "expected an expression");
		}
	}

	uint32_t call() {
		const Token name = next();
		accept(Tok::Bang);
		expect(Tok::LParen, "'('");
		const FunctionDef* function = findFunction(name.text);
		if (!function) {
			fail(name, fmt::format(
				"function '{}' is not supported", name.text));
		}
		skipNewlines();
		if (function->fn == Fn::Exists || function->fn == Fn::Del) {
			const Token target = peek();
			if (target.type != Tok::Path || target.segments.empty()) {
				fail(target, fmt::format(
					"{} requires a field path", function->name));
			}
			if (function->fn == Fn::Del) {
				if (_out.read_only) {
					fail(name, "conditions cannot modify the event");
				}
			}
			next();
			skipNewlines();
			expect(Tok::RParen, "')'");
			const auto path = _out.path(target.segments);
			return function->fn == Fn::Exists
				? _out.exists(path) : _out.del(path);
		}

		std::array<uint32_t, MAX_FUNCTION_ARGS> slots;
		slots.fill(NONE);
		size_t positional = 0;
		while (peek().type != Tok::RParen) {
			size_t slot = positional;
			if (peek().type == Tok::Identifier && peek(1).type == Tok::Colon) {
				const Token& label = peek();
				slot = function->arity;
				for (size_t i = 0; i < function->arity; ++i) {
					if (function->params[i] == label.text) {
						slot = i;
					}
				}
				if (slot == function->arity) {
					fail(label, fmt::format("{} has no argument '{}'",
						function->name, label.text));
				}
				next();
				next();
			} else if (positional++ >= function->arity) {
				fail(peek(), fmt::format(
					"too many arguments for {}", function->name));
			}
			if (slots[slot] != NONE) {
				fail(peek(), fmt::format("argument '{}' of {} is given twice",
					function->params[slot], function->name));
			}
			slots[slot] = coalesce();
			skipNewlines();
			if (!accept(Tok::Comma)) {
				break;
			}
			skipNewlines();
		}
		expect(Tok::RParen, "')'");

		size_t count = 0;
		for (size_t i = 0; i < function->arity; ++i) {
			if (slots[i] != NONE) {
				count = i + 1;
			}
		}
		for (size_t i = 0; i < function->required; ++i) {
			if (slots[i] == NONE) {
				fail(name, fmt::format("{} is missing argument '{}'",
					function->name, function->params[i]));
			}
		}
		for (size_t i = 0; i < count; ++i) {
			if (slots[i] == NONE) {
				slots[i] = _out.literal(Value());
			}
		}
		if (count < function->required) {
			fail(name, fmt::format("{} is missing argument '{}'",
				function->name, function->params[count]));
		}
		Node node;
		node.op = Op::Call;
		node.fn = function->fn;
		node.type = function->type;
		node.first = static_cast<uint32_t>(_out.lists.size());
		node.count = static_cast<uint32_t>(count);
		uint16_t height = 0;
		for (size_t i = 0; i < count; ++i) {
			_out.lists.push_back(slots[i]);
			height = std::max(height, _out.heightOf(slots[i]));
		}
		return _out.add(node, height);
	}
};

// Builds the declarative predicate form onto the same node graph the VRL
// parser produces.
class PredicateBuilder {
public:
	explicit PredicateBuilder(Program::Impl& out) : _out(out) {}

	uint32_t build(const nlohmann::json& predicate, size_t depth = 0) {
		if (!predicate.is_object()) {
			throw CompileError("condition must be an object");
		}
		if (depth > 32) {
			throw CompileError("condition is nested too deeply");
		}
		std::string field;
		auto field_it = predicate.find("field");
		if (field_it != predicate.end()) {
			if (!field_it->is_string() ||
				field_it->get_ref<const std::string&>().empty()) {
				throw CompileError(
					"condition field must be a non-empty string");
			}
			field = field_it->get<std::string>();
		}

		uint32_t result = NONE;
		bool field_used = false;
		auto conjoin = [&](uint32_t term) {
			result = result == NONE
				? term : _out.binary(Op::And, result, term);
		};
		auto requireField = [&](const std::string& key) {
			if (field.empty()) {
				throw CompileError(fmt::format(
					"condition '{}' requires a field", key));
			}
			field_used = true;
			return _out.path({PathSegment::field(field)});
		};

		for (const auto& [key, value] : predicate.items()) {
			Op op;
			if (key == "field") {
				continue;
			}
			if (key == "all" || key == "any") {
				if (!value.is_array() || value.empty()) {
					throw CompileError(fmt::format(
						"condition '{}' must be a non-empty array", key));
				}
				uint32_t group = NONE;
				for (const auto& item : value) {
					const auto term = build(item, depth + 1);
					group = group == NONE ? term : _out.binary(
						key == "all" ? Op::And : Op::Or, group, term);
				}
				conjoin(group);
			} else if (key == "not") {
				conjoin(_out.negate(build(value, depth + 1)));
			} else if (key == "exists") {
				if (!value.is_boolean()) {
					throw CompileError("condition 'exists' must be a boolean");
				}
				const auto exists = _out.exists(requireField(key));
				conjoin(value.get<bool>() ? exists : _out.negate(exists));
			} else if (comparison(key, op)) {
				const bool ordering = op != Op::Eq && op != Op::Ne;
				const auto compared = _out.binary(op,
					_out.pathValue(requireField(key)),
					literal(key, value, ordering));
				// Ordering a field against a value of another type is an
				// error in VRL; a declarative predicate just does not match.
				conjoin(ordering ? _out.binary(Op::Coalesce, compared,
					_out.literal(Value::ofBoolean(false))) : compared);
			} else {
				throw CompileError(fmt::format(
					"unknown condition key '{}'", key));
			}
		}
		if (!field.empty() && !field_used) {
			throw CompileError(fmt::format(
				"condition on field '{}' has no operator", field));
		}
		if (result == NONE) {
			throw CompileError("condition is empty");
		}
		return result;
	}

private:
	Program::Impl& _out;

	static bool comparison(const std::string& key, Op& op) {
		static constexpr std::pair<std::string_view, Op> operators[] = {
			{"equals", Op::Eq}, {"not_equals", Op::Ne},
			{"greater_than", Op::Gt}, {"greater_or_equal", Op::Ge},
			{"less_than", Op::Lt}, {"less_or_equal", Op::Le}};
		for (const auto& [name, candidate] : operators) {
			if (name == key) {
				op = candidate;
				return true;
			}
		}
		return false;
	}

	uint32_t literal(const std::string& key, const nlohmann::json& value,
		bool ordering) {
		if (value.is_string()) {
			return _out.literalString(value.get<std::string>());
		}
		if (value.is_number_unsigned() && value.get<uint64_t>() >
			static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
			throw CompileError(fmt::format(
				"condition '{}' integer is out of range", key));
		}
		if (value.is_number_integer()) {
			return _out.literal(Value::ofInteger(value.get<int64_t>()));
		}
		if (value.is_number_float()) {
			return _out.literal(Value::ofFloat(value.get<double>()));
		}
		if (!ordering && value.is_boolean()) {
			return _out.literal(Value::ofBoolean(value.get<bool>()));
		}
		throw CompileError(fmt::format("condition '{}' must be {}", key,
			ordering ? "a number or a string"
				: "a string, number, or boolean"));
	}
};

#define VRL_TRY(expression) \
	do { \
		const Outcome vrl_outcome = (expression); \
		if (vrl_outcome != Outcome::Ok) { \
			return vrl_outcome; \
		} \
	} while (0)

class Exec {
public:
	Exec(const Program::Impl& program, StackLogFrame& frame, Arena& arena)
		: _program(program), _frame(frame), _arena(arena),
		  _locals(program.locals.size()) {}

	// The nodes that make up almost every condition are handled here, in a
	// function small enough to stay cheap to call; everything else goes
	// through evalGeneral().
	Outcome eval(uint32_t index, Value& out) {
		const Node& node = _program.nodes[index];
		switch (node.op) {
			case Op::Literal:
				out = _program.constants[node.a];
				return Outcome::Ok;
			case Op::Path:
				load(_program.paths[node.a], out);
				return Outcome::Ok;
			case Op::Local:
				loadLocal(node.a, _program.paths[node.b], out);
				return Outcome::Ok;
			case Op::Exists: {
				const PathRef& path = _program.paths[node.a];
				bool present = false;
				if (MsgPackElement* top = find(path)) {
					if (path.segments.size() == 1) {
						present = true;
					} else {
						Value base;
						readElement(*top, base);
						present = loadPath(base, path, 1, out);
					}
				}
				out.setBoolean(present);
				return Outcome::Ok;
			}
			case Op::EqConst:
			case Op::NeConst:
				out.setBoolean(equalsConstant(
					find(_program.paths[node.a]),
					_program.constants[node.b]) == (node.op == Op::EqConst));
				return Outcome::Ok;
			case Op::And: {
				VRL_TRY(eval(node.a, out));
				if (out.kind == Kind::Null ||
					(out.kind == Kind::Boolean && !out.boolean)) {
					out.setBoolean(false);
					return Outcome::Ok;
				}
				if (out.kind != Kind::Boolean) {
					return fail("'&&' requires boolean operands");
				}
				VRL_TRY(eval(node.b, out));
				if (out.kind != Kind::Boolean && out.kind != Kind::Null) {
					return fail("'&&' requires boolean operands");
				}
				out.setBoolean(out.kind == Kind::Boolean && out.boolean);
				return Outcome::Ok;
			}
			case Op::Or:
				VRL_TRY(eval(node.a, out));
				if (out.kind == Kind::Null ||
					(out.kind == Kind::Boolean && !out.boolean)) {
					return eval(node.b, out);
				}
				return Outcome::Ok;
			case Op::Not:
				VRL_TRY(eval(node.a, out));
				if (out.kind != Kind::Boolean) {
					return fail("'!' requires a boolean");
				}
				out.setBoolean(!out.boolean);
				return Outcome::Ok;
			default:
				return evalGeneral(node, out);
		}
	}

private:
	const Program::Impl& _program;
	StackLogFrame& _frame;
	Arena& _arena;
	std::vector<Value> _locals;

	Outcome assignTarget(const Program::Impl::CaptureTarget& target,
		const Value& value) {
		if (target.local) {
			_locals[target.index] = value;
			return Outcome::Ok;
		}
		return store(_program.paths[target.index], value);
	}

	Outcome buildLiteral(const Node& node, bool map, Value& out) {
		std::string encoded;
		auto writeContainerHeader = [&](size_t count, bool is_map) {
			if (count <= 15) {
				encoded.push_back(static_cast<char>(
					(is_map ? 0x80 : 0x90) | count));
			} else if (count <= std::numeric_limits<uint16_t>::max()) {
				encoded.push_back(static_cast<char>(is_map ? 0xde : 0xdc));
				appendBigEndian(encoded, count, 2);
			} else if (count <= std::numeric_limits<uint32_t>::max()) {
				encoded.push_back(static_cast<char>(is_map ? 0xdf : 0xdd));
				appendBigEndian(encoded, count, 4);
			} else {
				return false;
			}
			return true;
		};
		if (!writeContainerHeader(node.count, map)) {
			return fail("literal has too many elements");
		}
		if (map) {
			for (uint32_t i = 0; i < node.count; ++i) {
				const auto& key = _program.constants[
					_program.lists[node.first + i * 2]];
				appendMsgPackString(key.bytes, encoded);
				Value value;
				VRL_TRY(eval(_program.lists[node.first + i * 2 + 1],
					value));
				appendValueMsgPack(value, encoded);
			}
		} else {
			for (uint32_t i = 0; i < node.count; ++i) {
				Value value;
				VRL_TRY(eval(_program.lists[node.first + i], value));
				appendValueMsgPack(value, encoded);
			}
		}
		out.kind = Kind::Opaque;
		out.opaque = map ? MsgPackType::Map : MsgPackType::Array;
		out.bytes = _arena.store(encoded);
		return Outcome::Ok;
	}

	Outcome assignRootValue(const Value& value, Value& out) {
		if (value.kind != Kind::Opaque ||
			value.opaque != MsgPackType::Map) {
			return fail("root assignment requires an object");
		}
		StackLogFrame replacement;
		size_t total = 0;
		const bool valid = MsgPackWalker::forEachMap(value.bytes,
			[&](const MsgPackElement& element) {
				++total;
				if (replacement.count < MAX_FIELDS_PER_LOG) {
					replacement.elements[replacement.count++] = element;
				}
			});
		if (!valid) {
			return fail("root assignment requires a valid object");
		}
		if (total > MAX_FIELDS_PER_LOG) {
			return fail("the event already holds the maximum number of fields");
		}
		_frame = replacement;
		out.setNull();
		return Outcome::Ok;
	}

	__attribute__((noinline))
	Outcome evalGeneral(const Node& node, Value& out) {
		switch (node.op) {
			case Op::Eq: case Op::Ne: {
				Value left;
				Value right;
				VRL_TRY(eval(node.a, left));
				VRL_TRY(eval(node.b, right));
				out.setBoolean(
					looseEquals(left, right) == (node.op == Op::Eq));
				return Outcome::Ok;
			}
			case Op::Lt: case Op::Le: case Op::Gt: case Op::Ge: {
				Value left;
				Value right;
				VRL_TRY(eval(node.a, left));
				VRL_TRY(eval(node.b, right));
				int compared = 0;
				if (!order(left, right, compared)) {
					return fail("values of these types cannot be compared");
				}
				out.setBoolean(
					node.op == Op::Lt ? compared < 0 :
					node.op == Op::Le ? compared <= 0 :
					node.op == Op::Gt ? compared > 0 : compared >= 0);
				return Outcome::Ok;
			}
			case Op::Coalesce: {
				const Outcome outcome = eval(node.a, out);
				return outcome == Outcome::Error ? eval(node.b, out) : outcome;
			}
			case Op::Add: case Op::Sub: case Op::Mul: case Op::Div: {
				Value left;
				Value right;
				VRL_TRY(eval(node.a, left));
				VRL_TRY(eval(node.b, right));
				return arithmetic(node.op, left, right, out);
			}
			case Op::Merge: {
				Value left;
				Value right;
				VRL_TRY(eval(node.a, left));
				VRL_TRY(eval(node.b, right));
				return mergeValues(left, right, out);
			}
			case Op::Call:
				return call(node, out);
			case Op::ObjectLiteral:
				return buildLiteral(node, true, out);
			case Op::ArrayLiteral:
				return buildLiteral(node, false, out);
			case Op::Del:
				remove(_program.paths[node.a], out);
				return Outcome::Ok;
			case Op::Assign:
				VRL_TRY(eval(node.b, out));
				return store(_program.paths[node.a], out);
			case Op::AssignLocal:
				VRL_TRY(eval(node.b, out));
				_locals[node.a] = out;
				return Outcome::Ok;
			case Op::AssignCapture: {
				const auto& capture = _program.captures[node.a];
				Value result;
				const Outcome result_outcome = eval(node.b, result);
				Value error;
				if (result_outcome == Outcome::Ok) {
					error.setNull();
				} else if (result_outcome == Outcome::Error) {
					error = Value::ofBytes(_arena.store(
						_program.error ? std::string_view(_program.error) :
							std::string_view("runtime error")));
					result.setNull();
				} else {
					return result_outcome;
				}
				VRL_TRY(assignTarget(capture.value, result));
				VRL_TRY(assignTarget(capture.error, error));
				out.setNull();
				return Outcome::Ok;
			}
			case Op::MergeAssign: {
				Value right;
				VRL_TRY(eval(node.b, right));
				if (node.a == NONE) {
					return mergeIntoFrame(right, out);
				}
				MsgPackElement* target = find(_program.paths[node.a]);
				if (!target) {
					return fail("object merge target does not exist");
				}
				Value left = fromElement(*target);
				Value merged;
				VRL_TRY(mergeValues(left, right, merged));
				*target = toElement(_program.paths[node.a].key, merged);
				out.setNull();
				return Outcome::Ok;
			}
			case Op::Rename:
				return rename(_program.paths[node.a],
					_program.paths[node.b], out);
			case Op::AssignRoot:
				return assignRoot(node, out);
			case Op::AssignRootValue: {
				Value value;
				VRL_TRY(eval(node.b, value));
				return assignRootValue(value, out);
			}
			case Op::If: {
				Value predicate;
				VRL_TRY(eval(node.a, predicate));
				if (predicate.kind != Kind::Boolean) {
					return fail("'if' requires a boolean predicate");
				}
				if (predicate.boolean) {
					return eval(node.b, out);
				}
				if (node.c != NONE) {
					return eval(node.c, out);
				}
				out = Value();
				return Outcome::Ok;
			}
			case Op::Block:
				for (uint32_t i = 0; i < node.count; ++i) {
					VRL_TRY(eval(_program.lists[node.first + i], out));
				}
				return Outcome::Ok;
			case Op::Abort:
				return Outcome::Abort;
			default:
				return fail("invalid program");
		}
	}

	// `element` is null when the field is missing, which reads as null.
	static bool equalsConstant(const MsgPackElement* element,
		const Value& constant) noexcept {
		if (!element) {
			return constant.kind == Kind::Null;
		}
		if (constant.kind == Kind::Bytes) {
			return element->type == MsgPackType::String &&
				sameBytes(element->val, constant.bytes);
		}
		Value value;
		readElement(*element, value);
		return looseEquals(value, constant);
	}

	Outcome fail(const char* reason) {
		_program.error = reason;
		return Outcome::Error;
	}

	Outcome fail(std::string reason) {
		_program.error_storage = std::move(reason);
		_program.error = _program.error_storage.c_str();
		return Outcome::Error;
	}

	static size_t encodedStringSize(std::string_view value) {
		if (value.size() <= 31) {
			return 1 + value.size();
		}
		if (value.size() <= std::numeric_limits<uint8_t>::max()) {
			return 2 + value.size();
		}
		if (value.size() <= std::numeric_limits<uint16_t>::max()) {
			return 3 + value.size();
		}
		if (value.size() <= std::numeric_limits<uint32_t>::max()) {
			return 5 + value.size();
		}
		return 0;
	}

	static size_t encodedValueSize(const MsgPackElement& value) {
		switch (value.type) {
			case MsgPackType::String:
				return encodedStringSize(value.val);
			case MsgPackType::Integer:
				return 9;
			case MsgPackType::Float:
				return 9;
			case MsgPackType::Boolean:
			case MsgPackType::Null:
				return 1;
			case MsgPackType::Map:
			case MsgPackType::Array:
				return value.val.size();
		}
		return 0;
	}

	static bool addSize(size_t& total, size_t value) {
		if (value > std::numeric_limits<size_t>::max() - total) {
			return false;
		}
		total += value;
		return true;
	}

	static size_t mapHeaderSize(size_t count) {
		if (count <= 15) {
			return 1;
		}
		if (count <= std::numeric_limits<uint16_t>::max()) {
			return 3;
		}
		if (count <= std::numeric_limits<uint32_t>::max()) {
			return 5;
		}
		return 0;
	}

	static void writeBigEndian(char*& target, uint64_t value, size_t bytes) {
		for (size_t i = bytes; i > 0; --i) {
			*target++ = static_cast<char>(value >> ((i - 1) * 8));
		}
	}

	static void writeString(char*& target, std::string_view value) {
		if (value.size() <= 31) {
			*target++ = static_cast<char>(0xa0 | value.size());
		} else if (value.size() <= std::numeric_limits<uint8_t>::max()) {
			*target++ = static_cast<char>(0xd9);
			writeBigEndian(target, value.size(), 1);
		} else if (value.size() <= std::numeric_limits<uint16_t>::max()) {
			*target++ = static_cast<char>(0xda);
			writeBigEndian(target, value.size(), 2);
		} else {
			*target++ = static_cast<char>(0xdb);
			writeBigEndian(target, value.size(), 4);
		}
		std::memcpy(target, value.data(), value.size());
		target += value.size();
	}

	static void writeValue(char*& target, const MsgPackElement& value) {
		switch (value.type) {
			case MsgPackType::String:
				writeString(target, value.val);
				return;
			case MsgPackType::Integer:
				*target++ = static_cast<char>(0xd3);
				writeBigEndian(target, static_cast<uint64_t>(
					value.as_int()), 8);
				return;
			case MsgPackType::Float: {
				*target++ = static_cast<char>(0xcb);
				uint64_t bits = 0;
				const double number = value.as_float();
				std::memcpy(&bits, &number, sizeof(bits));
				writeBigEndian(target, bits, 8);
				return;
			}
			case MsgPackType::Boolean:
				*target++ = static_cast<char>(
					!value.val.empty() && value.val[0] != 0 ? 0xc3 : 0xc2);
				return;
			case MsgPackType::Null:
				*target++ = static_cast<char>(0xc0);
				return;
			case MsgPackType::Map:
			case MsgPackType::Array:
				std::memcpy(target, value.val.data(), value.val.size());
				target += value.val.size();
				return;
		}
	}

	MsgPackElement* find(const PathRef& path) {
		const std::string_view key = path.key;
		MsgPackElement* elements = _frame.elements.data();
		const size_t count = _frame.count;
		if (path.hint < count && sameBytes(elements[path.hint].key, key)) {
			return &elements[path.hint];
		}
		for (size_t i = 0; i < count; ++i) {
			if (sameBytes(elements[i].key, key)) {
				path.hint = static_cast<uint8_t>(i);
				return &elements[i];
			}
		}
		return nullptr;
	}

	Outcome mergeValues(const Value& left, const Value& right, Value& out) {
		if (left.kind != Kind::Opaque ||
			left.opaque != MsgPackType::Map ||
			right.kind != Kind::Opaque ||
			right.opaque != MsgPackType::Map) {
			return fail("object merge requires two maps");
		}
		size_t left_count = 0;
		size_t right_count = 0;
		size_t total = 0;
		bool size_ok = true;
		const bool left_valid = MsgPackWalker::forEachMap(left.bytes,
			[&](const MsgPackElement& value) {
				MsgPackElement ignored;
				if (MsgPackWalker::findMapValue(
					right.bytes, value.key, ignored)) {
					return;
				}
				++left_count;
				const size_t key_size = encodedStringSize(value.key);
				const size_t value_size = encodedValueSize(value);
				if (key_size == 0 || value_size == 0 ||
					!addSize(total, key_size) ||
					!addSize(total, value_size)) {
					size_ok = false;
				}
			});
		if (!left_valid) {
			return fail("object merge requires two maps");
		}
		if (!size_ok) {
			return fail("object merge result is too large");
		}
		const bool right_valid = MsgPackWalker::forEachMap(right.bytes,
			[&](const MsgPackElement& value) {
				++right_count;
				const size_t key_size = encodedStringSize(value.key);
				const size_t value_size = encodedValueSize(value);
				if (key_size == 0 || value_size == 0 ||
					!addSize(total, key_size) ||
					!addSize(total, value_size)) {
					size_ok = false;
				}
			});
		if (!right_valid) {
			return fail("object merge requires two maps");
		}
		if (!size_ok) {
			return fail("object merge result is too large");
		}
		if (right_count > std::numeric_limits<size_t>::max() - left_count) {
			return fail("object merge result is too large");
		}
		const size_t count = left_count + right_count;
		const size_t header_size = mapHeaderSize(count);
		if (header_size == 0 || !addSize(total, header_size)) {
			return fail("object merge result is too large");
		}
		char* target = _arena.allocate(total);
		char* cursor = target;
		if (count <= 15) {
			*cursor++ = static_cast<char>(0x80 | count);
		} else if (count <= std::numeric_limits<uint16_t>::max()) {
			*cursor++ = static_cast<char>(0xde);
			writeBigEndian(cursor, count, 2);
		} else {
			*cursor++ = static_cast<char>(0xdf);
			writeBigEndian(cursor, count, 4);
		}
		bool valid = MsgPackWalker::forEachMap(left.bytes,
			[&](const MsgPackElement& value) {
				MsgPackElement ignored;
				if (MsgPackWalker::findMapValue(
					right.bytes, value.key, ignored)) {
					return;
				}
				writeString(cursor, value.key);
				writeValue(cursor, value);
			});
		valid = valid && MsgPackWalker::forEachMap(right.bytes,
			[&](const MsgPackElement& value) {
				writeString(cursor, value.key);
				writeValue(cursor, value);
			});
		if (!valid || static_cast<size_t>(cursor - target) != total) {
			return fail("object merge failed to encode");
		}
		out.kind = Kind::Opaque;
		out.opaque = MsgPackType::Map;
		out.bytes = std::string_view(target, total);
		return Outcome::Ok;
	}

	Outcome mergeIntoFrame(const Value& right, Value& out) {
		if (right.kind != Kind::Opaque ||
			right.opaque != MsgPackType::Map) {
			return fail("object merge requires a map");
		}
		bool capacity_ok = true;
		const bool valid = MsgPackWalker::forEachMap(right.bytes,
			[&](const MsgPackElement& overlay) {
			MsgPackElement* existing = nullptr;
			for (size_t j = 0; j < _frame.count; ++j) {
				if (sameBytes(_frame.elements[j].key,
					overlay.key)) {
					existing = &_frame.elements[j];
					break;
				}
			}
			if (existing) {
				*existing = overlay;
				return;
			}
			if (_frame.count >= MAX_FIELDS_PER_LOG) {
				capacity_ok = false;
				return;
			}
			_frame.elements[_frame.count++] = overlay;
		});
		if (!valid) {
			return fail("object merge requires a valid map");
		}
		if (!capacity_ok) {
			return fail("the event already holds the maximum number of fields");
		}
		out.setNull();
		return Outcome::Ok;
	}

	// A missing path reads as null; the result tells the two apart.
	bool load(const PathRef& path, Value& out) {
		const MsgPackElement* top = find(path);
		if (!top) {
			out.setNull();
			return false;
		}
		Value base = fromElement(*top);
		return loadPath(base, path, 1, out);
	}

	bool loadLocal(uint32_t local, const PathRef& path, Value& out) {
		if (local >= _locals.size()) {
			out.setNull();
			return false;
		}
		if (path.segments.empty()) {
			out = _locals[local];
			return true;
		}
		return loadPath(_locals[local], path, 0, out);
	}

	bool loadPath(const Value& base, const PathRef& path,
		size_t segment, Value& out) {
		if (segment == path.segments.size()) {
			out = base;
			return true;
		}
		if (base.kind != Kind::Opaque) {
			out.setNull();
			return false;
		}
		MsgPackElement child;
		const auto& part = path.segments[segment];
		const bool found = part.is_index
			? MsgPackWalker::findArrayValue(
				base.bytes, part.position, child)
			: MsgPackWalker::findMapValue(
				base.bytes, part.name, child);
		if (!found) {
			out.setNull();
			return false;
		}
		Value next;
		readElement(child, next);
		return loadPath(next, path, segment + 1, out);
	}

	std::string_view wireBytes(const Value& value, uint64_t bits) {
		if (!value.bytes.empty()) {
			return value.bytes;
		}
		char* encoded = _arena.allocate(sizeof(bits));
		encodeBigEndian(bits, encoded);
		return std::string_view(encoded, sizeof(bits));
	}

	MsgPackElement toElement(std::string_view key, const Value& value) {
		switch (value.kind) {
			case Kind::Null:
				return {MsgPackType::Null, key, {}};
			case Kind::Boolean:
				return {MsgPackType::Boolean, key, std::string_view(
					value.boolean ? &TRUE_BYTE : &FALSE_BYTE, 1)};
			case Kind::Integer:
				return {MsgPackType::Integer, key, wireBytes(
					value, static_cast<uint64_t>(value.integer))};
			case Kind::Float:
				return {MsgPackType::Float, key,
					wireBytes(value, floatBits(value.real))};
			case Kind::Bytes:
				return {MsgPackType::String, key, value.bytes};
			case Kind::Opaque:
				return {value.opaque, key, value.bytes};
		}
		return {MsgPackType::Null, key, {}};
	}

	// The helpers below are kept out of line so that their buffers and
	// register use do not burden the two recursive evaluation functions.
	__attribute__((noinline))
	Outcome store(const PathRef& path, const Value& value) {
		if (path.segments.size() > 1) {
			return storeNested(path, value);
		}
		const MsgPackElement element =
			toElement(path.key, value);
		if (MsgPackElement* existing = find(path)) {
			*existing = element;
			return Outcome::Ok;
		}

		if (_frame.count >= MAX_FIELDS_PER_LOG) {
			return fail("the event already holds the maximum number of fields");
		}
		_frame.elements[_frame.count++] = element;
		return Outcome::Ok;
	}

	Outcome storeNested(const PathRef& path, const Value& value) {
		MsgPackElement* existing = find(path);
		nlohmann::json container = path.segments[1].is_index
			? nlohmann::json::array() : nlohmann::json::object();
		if (existing) {
			Value current = fromElement(*existing);
			if (!valueToJson(current, container)) {
				return fail("nested assignment target is not a JSON value");
			}
		}
		nlohmann::json replacement;
		if (!valueToJson(value, replacement)) {
			return fail("nested assignment value is not a JSON value");
		}
		nlohmann::json* current = &container;
		for (size_t i = 1; i + 1 < path.segments.size(); ++i) {
			const auto& segment = path.segments[i];
			const auto& next = path.segments[i + 1];
			if (segment.is_index) {
				if (!current->is_array() ||
					segment.position > 1'000'000) {
					return fail("nested assignment requires an array");
				}
				if (current->size() <= segment.position) {
					while (current->size() <= segment.position) {
						current->push_back(nullptr);
					}
				}
				current = &(*current)[segment.position];
			} else {
				if (!current->is_object()) {
					*current = nlohmann::json::object();
				}
				current = &(*current)[segment.name];
			}
			if (next.is_index && !current->is_array()) {
				*current = nlohmann::json::array();
			} else if (!next.is_index && !current->is_object()) {
				*current = nlohmann::json::object();
			}
		}
		const auto& target = path.segments.back();
		if (target.is_index) {
			if (!current->is_array() || target.position > 1'000'000) {
				return fail("nested assignment requires an array");
			}
			if (current->size() <= target.position) {
				while (current->size() <= target.position) {
					current->push_back(nullptr);
				}
			}
			(*current)[target.position] = std::move(replacement);
		} else {
			if (!current->is_object()) {
				*current = nlohmann::json::object();
			}
			(*current)[target.name] = std::move(replacement);
		}
		Value encoded;
		if (jsonValue(container, encoded) != Outcome::Ok) {
			return Outcome::Error;
		}
		const MsgPackElement element = toElement(path.key, encoded);
		if (existing) {
			*existing = element;
			return Outcome::Ok;
		}
		if (_frame.count >= MAX_FIELDS_PER_LOG) {
			return fail("the event already holds the maximum number of fields");
		}
		_frame.elements[_frame.count++] = element;
		return Outcome::Ok;
	}

	__attribute__((noinline))
	Outcome assignRoot(const Node& node, Value& out) {
		Value values[MAX_FIELDS_PER_LOG];
		for (uint32_t i = 0; i < node.count; ++i) {
			const Outcome outcome = eval(
				_program.lists[node.first + 2 * i + 1], values[i]);
			if (outcome != Outcome::Ok) {
				return outcome;
			}
		}
		_frame.count = 0;
		for (uint32_t i = 0; i < node.count; ++i) {
			const auto& key =
				_program.constants[_program.lists[node.first + 2 * i]];
			_frame.elements[_frame.count++] = toElement(key.bytes, values[i]);
		}
		out = Value();
		return Outcome::Ok;
	}

	void erase(size_t index) {
		for (size_t i = index; i + 1 < _frame.count; ++i) {
			_frame.elements[i] = _frame.elements[i + 1];
		}
		--_frame.count;
	}

	void remove(const PathRef& path, Value& out) {
		if (path.segments.size() > 1) {
			removeNested(path, out);
			return;
		}
		MsgPackElement* existing = find(path);
		if (!existing) {
			out = Value();
			return;
		}
		out = fromElement(*existing);
		erase(static_cast<size_t>(existing - _frame.elements.data()));
	}

	void removeNested(const PathRef& path, Value& out) {
		MsgPackElement* existing = find(path);
		if (!existing) {
			out = Value();
			return;
		}
		Value current = fromElement(*existing);
		nlohmann::json container;
		if (!valueToJson(current, container)) {
			out = Value();
			return;
		}
		nlohmann::json* parent = &container;
		for (size_t i = 1; i + 1 < path.segments.size(); ++i) {
			const auto& segment = path.segments[i];
			if (segment.is_index) {
				if (!parent->is_array() ||
					segment.position >= parent->size()) {
					out = Value();
					return;
				}
				parent = &(*parent)[segment.position];
			} else {
				if (!parent->is_object()) {
					out = Value();
					return;
				}
				auto child = parent->find(segment.name);
				if (child == parent->end()) {
					out = Value();
					return;
				}
				parent = &*child;
			}
		}
		const auto& target = path.segments.back();
		nlohmann::json removed;
		if (target.is_index) {
			if (!parent->is_array() || target.position >= parent->size()) {
				out = Value();
				return;
			}
			removed = (*parent)[target.position];
			parent->erase(parent->begin() + target.position);
		} else {
			if (!parent->is_object()) {
				out = Value();
				return;
			}
			auto child = parent->find(target.name);
			if (child == parent->end()) {
				out = Value();
				return;
			}
			removed = *child;
			parent->erase(child);
		}
		if (jsonValue(removed, out) != Outcome::Ok) {
			out = Value();
			return;
		}
		Value encoded;
		if (jsonValue(container, encoded) != Outcome::Ok) {
			return;
		}
		*existing = toElement(path.key, encoded);
	}

	// `.to = del(.from)`: retitles the field where it stands, so the record
	// keeps its field order and no element is moved unless `.to` existed.
	__attribute__((noinline))
	Outcome rename(const PathRef& to, const PathRef& from, Value& out) {
		MsgPackElement* source = find(from);
		if (!source) {
			out = Value();
			return store(to, out);
		}
		out = fromElement(*source);
		const std::string_view key = to.key;
		if (sameBytes(source->key, key)) {
			return Outcome::Ok;
		}
		if (MsgPackElement* target = find(to)) {
			auto source_index =
				static_cast<size_t>(source - _frame.elements.data());
			const auto target_index =
				static_cast<size_t>(target - _frame.elements.data());
			erase(target_index);
			if (source_index > target_index) {
				--source_index;
			}
			source = &_frame.elements[source_index];
		}
		source->key = key;
		return Outcome::Ok;
	}

	__attribute__((noinline))
	Outcome arithmetic(Op op, const Value& left, const Value& right,
		Value& out) {
		if (op == Op::Add) {
			if (left.kind == Kind::Bytes && right.kind == Kind::Bytes) {
				out = Value::ofBytes(concatenate(left.bytes, right.bytes));
				return Outcome::Ok;
			}
			if (left.kind == Kind::Bytes && right.kind == Kind::Null) {
				out = left;
				return Outcome::Ok;
			}
			if (left.kind == Kind::Null && right.kind == Kind::Bytes) {
				out = right;
				return Outcome::Ok;
			}
		}
		if (!isNumber(left) || !isNumber(right)) {
			return fail("arithmetic requires numeric operands");
		}
		if (op == Op::Div) {
			const double divisor = asDouble(right);
			if (divisor == 0.0) {
				return fail("division by zero");
			}
			out = Value::ofFloat(asDouble(left) / divisor);
			return Outcome::Ok;
		}
		if (left.kind == Kind::Integer && right.kind == Kind::Integer) {
			const auto a = static_cast<uint64_t>(left.integer);
			const auto b = static_cast<uint64_t>(right.integer);
			const uint64_t result =
				op == Op::Add ? a + b : op == Op::Sub ? a - b : a * b;
			out = Value::ofInteger(static_cast<int64_t>(result));
			return Outcome::Ok;
		}
		const double a = asDouble(left);
		const double b = asDouble(right);
		out = Value::ofFloat(
			op == Op::Add ? a + b : op == Op::Sub ? a - b : a * b);
		return Outcome::Ok;
	}

	std::string_view concatenate(std::string_view left, std::string_view right) {
		if (left.empty()) {
			return right;
		}
		if (right.empty()) {
			return left;
		}
		char* joined = _arena.allocate(left.size() + right.size());
		std::memcpy(joined, left.data(), left.size());
		std::memcpy(joined + left.size(), right.data(), right.size());
		return std::string_view(joined, left.size() + right.size());
	}

	template <typename Map>
	std::string_view mapCase(std::string_view text, Map map) {
		size_t first = 0;
		while (first < text.size() && map(text[first]) == text[first]) {
			++first;
		}
		if (first == text.size()) {
			return text;
		}
		char* mapped = _arena.allocate(text.size());
		std::memcpy(mapped, text.data(), first);
		for (size_t i = first; i < text.size(); ++i) {
			mapped[i] = map(text[i]);
		}
		return std::string_view(mapped, text.size());
	}

	__attribute__((noinline))
	Outcome toInteger(const Value& value, Value& out) {
		switch (value.kind) {
			case Kind::Integer:
				out = value;
				return Outcome::Ok;
			case Kind::Float: {
				constexpr double limit = 9223372036854775808.0;
				const double real = value.real;
				out = Value::ofInteger(
					real >= limit ? std::numeric_limits<int64_t>::max() :
					real < -limit ? std::numeric_limits<int64_t>::min() :
					static_cast<int64_t>(real));
				return Outcome::Ok;
			}
			case Kind::Boolean:
				out = Value::ofInteger(value.boolean ? 1 : 0);
				return Outcome::Ok;
			case Kind::Null:
				out = Value::ofInteger(0);
				return Outcome::Ok;
			case Kind::Bytes: {
				int64_t parsed = 0;
				if (!parseInteger(value.bytes, parsed)) {
					return fail("to_int: the string is not an integer");
				}
				out.setInteger(parsed);
				return Outcome::Ok;
			}
			default:
				return fail("to_int: unsupported value type");
		}
	}

	__attribute__((noinline))
	Outcome toFloat(const Value& value, Value& out) {
		switch (value.kind) {
			case Kind::Float:
				out = value;
				return Outcome::Ok;
			case Kind::Integer:
				out = Value::ofFloat(static_cast<double>(value.integer));
				return Outcome::Ok;
			case Kind::Boolean:
				out = Value::ofFloat(value.boolean ? 1.0 : 0.0);
				return Outcome::Ok;
			case Kind::Null:
				out = Value::ofFloat(0.0);
				return Outcome::Ok;
			case Kind::Bytes: {
				double parsed = 0.0;
				if (!parseFloat(value.bytes, parsed)) {
					return fail("to_float: the string is not a number");
				}
				out = Value::ofFloat(parsed);
				return Outcome::Ok;
			}
			default:
				return fail("to_float: unsupported value type");
		}
	}

	__attribute__((noinline))
	Outcome toBoolean(const Value& value, Value& out) {
		switch (value.kind) {
			case Kind::Boolean:
				out = value;
				return Outcome::Ok;
			case Kind::Integer:
				out = Value::ofBoolean(value.integer != 0);
				return Outcome::Ok;
			case Kind::Float:
				out = Value::ofBoolean(value.real != 0.0);
				return Outcome::Ok;
			case Kind::Null:
				out = Value::ofBoolean(false);
				return Outcome::Ok;
			case Kind::Bytes: {
				bool parsed = false;
				if (!parseBoolean(value.bytes, parsed)) {
					return fail("to_bool: the string is not a boolean");
				}
				out = Value::ofBoolean(parsed);
				return Outcome::Ok;
			}
			default:
				return fail("to_bool: unsupported value type");
		}
	}

	__attribute__((noinline))
	Outcome toText(const Value& value, Value& out) {
		switch (value.kind) {
			case Kind::Bytes:
				out = value;
				return Outcome::Ok;
			case Kind::Integer: {
				char buffer[24];
				auto [end, error] = std::to_chars(
					buffer, buffer + sizeof(buffer), value.integer);
				out = Value::ofBytes(_arena.store(std::string_view(
					buffer, static_cast<size_t>(end - buffer))));
				return Outcome::Ok;
			}
			case Kind::Float: {
				char buffer[FLOAT_TEXT_BYTES];
				const size_t size =
					formatFloatInto(buffer, sizeof(buffer), value.real);
				out = Value::ofBytes(
					_arena.store(std::string_view(buffer, size)));
				return Outcome::Ok;
			}
			case Kind::Boolean:
				out = Value::ofBytes(value.boolean ? "true" : "false");
				return Outcome::Ok;
			case Kind::Null:
				out = Value::ofBytes({});
				return Outcome::Ok;
			default:
				return fail("to_string: unsupported value type");
		}
	}

	Outcome stripWhitespace(const Value& value, Value& out) {
		if (value.kind != Kind::Bytes) {
			return fail("strip_whitespace: expected a string");
		}
		size_t first = 0;
		size_t last = 0;
		for (size_t offset = 0; offset < value.bytes.size();) {
			uint32_t codepoint = 0;
			size_t width = 1;
			decodeUtf8(value.bytes, offset, codepoint, width);
			offset += width;
			if (!unicodeWhitespace(codepoint)) {
				if (first == 0 && offset != width) {
					first = offset - width;
				} else if (last == 0) {
					first = offset - width;
				}
				last = offset;
			}
		}
		if (last == 0) {
			out = Value::ofBytes({});
			return Outcome::Ok;
		}
		while (first < last) {
			uint32_t codepoint = 0;
			size_t width = 1;
			decodeUtf8(value.bytes, first, codepoint, width);
			if (!unicodeWhitespace(codepoint)) {
				break;
			}
			first += width;
		}
		out = Value::ofBytes(value.bytes.substr(first, last - first));
		return Outcome::Ok;
	}

	Outcome stringSlice(const Value& value, const Value& start_value,
		const Value& end_value, bool has_end, Value& out) {
		if (value.kind != Kind::Bytes ||
			start_value.kind != Kind::Integer ||
			(has_end && end_value.kind != Kind::Integer)) {
			return fail("slice: expected a string and integer indexes");
		}
		const int64_t length = static_cast<int64_t>(value.bytes.size());
		int64_t start = start_value.integer;
		if (start < 0) {
			start += length;
		}
		if (start < 0 || start > length) {
			return fail("slice: start is outside the string");
		}
		int64_t end = has_end ? end_value.integer : length;
		if (end < 0) {
			end += length;
		}
		if (end < start) {
			return fail("slice: end is before start");
		}
		end = std::min(end, length);
		out = Value::ofBytes(value.bytes.substr(
			static_cast<size_t>(start),
			static_cast<size_t>(end - start)));
		return Outcome::Ok;
	}

	Outcome truncateString(const Value& value, const Value& limit_value,
		const Value& suffix, Value& out) {
		if (value.kind != Kind::Bytes ||
			limit_value.kind != Kind::Integer ||
			suffix.kind != Kind::Bytes) {
			return fail("truncate: expected string, integer, and string");
		}
		const size_t limit = limit_value.integer <= 0
			? 0 : static_cast<size_t>(limit_value.integer);
		const size_t prefix = utf8PrefixBytes(value.bytes, limit);
		if (prefix == value.bytes.size()) {
			out = value;
			return Outcome::Ok;
		}
		if (suffix.bytes.empty()) {
			out = Value::ofBytes(value.bytes.substr(0, prefix));
			return Outcome::Ok;
		}
		char* result = _arena.allocate(prefix + suffix.bytes.size());
		std::memcpy(result, value.bytes.data(), prefix);
		std::memcpy(result + prefix, suffix.bytes.data(), suffix.bytes.size());
		out = Value::ofBytes(std::string_view(
			result, prefix + suffix.bytes.size()));
		return Outcome::Ok;
	}

	bool containerCount(const Value& value, bool map, size_t& count) {
		return value.kind == Kind::Opaque &&
			value.opaque == (map ? MsgPackType::Map : MsgPackType::Array) &&
			MsgPackWalker::containerLength(value.bytes, map, count);
	}

	Outcome lengthValue(const Value& value, Value& out) {
		if (value.kind == Kind::Bytes) {
			out = Value::ofInteger(static_cast<int64_t>(value.bytes.size()));
			return Outcome::Ok;
		}
		size_t count = 0;
		if (containerCount(value, true, count) ||
			containerCount(value, false, count)) {
			out = Value::ofInteger(static_cast<int64_t>(count));
			return Outcome::Ok;
		}
		return fail("length: expected a string, map, or array");
	}

	Outcome isEmptyValue(const Value& value, Value& out) {
		if (value.kind == Kind::Bytes) {
			out = Value::ofBoolean(value.bytes.empty());
			return Outcome::Ok;
		}
		size_t count = 0;
		if (containerCount(value, true, count) ||
			containerCount(value, false, count)) {
			out = Value::ofBoolean(count == 0);
			return Outcome::Ok;
		}
		return fail("is_empty: expected a string, map, or array");
	}

	Outcome dynamicGet(const Value& value, const Value& path, Value& out) {
		if (path.kind != Kind::Opaque ||
			path.opaque != MsgPackType::Array) {
			return fail("get: path must be an array");
		}
		Value current = value;
		bool missing = false;
		bool valid = true;
		const bool walked = MsgPackWalker::forEachArray(path.bytes,
			[&](const MsgPackElement& segment) {
				if (missing) {
					return;
				}
				Value next;
				if (segment.type == MsgPackType::String) {
					if (current.kind != Kind::Opaque ||
						current.opaque != MsgPackType::Map) {
						missing = true;
						return;
					}
					MsgPackElement child;
					if (!MsgPackWalker::findMapValue(
						current.bytes, segment.val, child)) {
						missing = true;
						return;
					}
					readElement(child, next);
				} else if (segment.type == MsgPackType::Integer) {
					if (current.kind != Kind::Opaque ||
						current.opaque != MsgPackType::Array) {
						missing = true;
						return;
					}
					size_t count = 0;
					if (!MsgPackWalker::containerLength(
						current.bytes, false, count)) {
						missing = true;
						return;
					}
					int64_t index = segment.as_int();
					size_t position = 0;
					if (index < 0) {
						const uint64_t magnitude =
							static_cast<uint64_t>(-(index + 1)) + 1;
						if (magnitude > count) {
							missing = true;
							return;
						}
						position = count - static_cast<size_t>(magnitude);
					} else {
						position = static_cast<uint64_t>(index);
						if (position >= count) {
							missing = true;
							return;
						}
					}
					MsgPackElement child;
					if (!MsgPackWalker::findArrayValue(
						current.bytes, position, child)) {
						missing = true;
						return;
					}
					readElement(child, next);
				} else {
					valid = false;
					return;
				}
				current = next;
			});
		if (!walked) {
			return fail("get: path is not a valid array");
		}
		if (!valid) {
			return fail("get: path segments must be strings or integers");
		}
		out = missing ? Value() : current;
		return Outcome::Ok;
	}

	Outcome includesValue(const Value& value, const Value& item, Value& out) {
		if (value.kind != Kind::Opaque ||
			value.opaque != MsgPackType::Array) {
			return fail("includes: expected an array");
		}
		bool included = false;
		const bool valid = MsgPackWalker::forEachArray(value.bytes,
			[&](const MsgPackElement& element) {
				Value candidate;
				readElement(element, candidate);
				included = included || looseEquals(candidate, item);
			});
		if (!valid) {
			return fail("includes: invalid array");
		}
		out = Value::ofBoolean(included);
		return Outcome::Ok;
	}

	Outcome findString(const Value& value, const Value& pattern,
		const Value& from, Value& out) {
		if (value.kind != Kind::Bytes || pattern.kind != Kind::Bytes ||
			from.kind != Kind::Integer) {
			return fail("find: expected strings and an integer offset");
		}
		if (from.integer < 0) {
			out.setNull();
			return Outcome::Ok;
		}
		const size_t position = value.bytes.find(
			pattern.bytes, static_cast<size_t>(from.integer));
		if (position == std::string_view::npos) {
			out.setNull();
		} else {
			out = Value::ofInteger(static_cast<int64_t>(position));
		}
		return Outcome::Ok;
	}

	Outcome parseIntegerValue(const Value& value, const Value& base,
		Value& out) {
		if (value.kind != Kind::Bytes ||
			(base.kind != Kind::Null && base.kind != Kind::Integer)) {
			return fail("parse_int: expected a string and optional integer base");
		}
		std::string_view text = value.bytes;
		int base_value = 10;
		size_t prefix = 0;
		if (base.kind == Kind::Integer) {
			if (base.integer < 2 || base.integer > 36) {
				return fail("parse_int: base must be between 2 and 36");
			}
			base_value = static_cast<int>(base.integer);
		} else if (text.size() >= 2 && text[0] == '0') {
			if (text[1] == 'b' || text[1] == 'B') {
				base_value = 2;
				prefix = 2;
			} else if (text[1] == 'o' || text[1] == 'O') {
				base_value = 8;
				prefix = 2;
			} else if (text[1] == 'x' || text[1] == 'X') {
				base_value = 16;
				prefix = 2;
			} else {
				base_value = 8;
			}
		}
		if (text.empty() || prefix >= text.size()) {
			return fail("parse_int: value is empty");
		}
		if (text[prefix] == '+') {
			++prefix;
		}
		int64_t parsed = 0;
		const char* begin = text.data() + prefix;
		const char* end = text.data() + text.size();
		auto [position, error] = std::from_chars(
			begin, end, parsed, base_value);
		if (error != std::errc() || position != end) {
			return fail("parse_int: value is not a valid integer");
		}
		out = Value::ofInteger(parsed);
		return Outcome::Ok;
	}

	Outcome roundNumber(Fn function, const Value& value,
		const Value& precision, Value& out) {
		if (!isNumber(value) ||
			(precision.kind != Kind::Null &&
				precision.kind != Kind::Integer)) {
			return fail("number rounding requires a number and integer precision");
		}
		if (value.kind == Kind::Integer) {
			out = value;
			return Outcome::Ok;
		}
		const int64_t places = precision.kind == Kind::Null
			? 0 : precision.integer;
		if (places < -308 || places > 308) {
			return fail("number rounding precision is outside [-308, 308]");
		}
		const double factor = std::pow(10.0, static_cast<double>(places));
		const double scaled = value.real * factor;
		double rounded = 0.0;
		if (function == Fn::Ceil) {
			rounded = std::ceil(scaled);
		} else if (function == Fn::Floor) {
			rounded = std::floor(scaled);
		} else {
			rounded = std::round(scaled);
		}
		out = Value::ofFloat(rounded / factor);
		return Outcome::Ok;
	}

	Outcome modulo(const Value& value, const Value& modulus, Value& out) {
		if (!isNumber(value) || !isNumber(modulus)) {
			return fail("mod: expected numeric operands");
		}
		if ((modulus.kind == Kind::Integer && modulus.integer == 0) ||
			(modulus.kind == Kind::Float && modulus.real == 0.0)) {
			return fail("mod: division by zero");
		}
		if (value.kind == Kind::Integer && modulus.kind == Kind::Integer) {
			if (value.integer == std::numeric_limits<int64_t>::min() &&
				modulus.integer == -1) {
				return fail("mod: integer overflow");
			}
			out = Value::ofInteger(value.integer % modulus.integer);
			return Outcome::Ok;
		}
		out = Value::ofFloat(std::fmod(
			asDouble(value), asDouble(modulus)));
		return Outcome::Ok;
	}

	bool valueToJson(const Value& value, nlohmann::json& out) {
		switch (value.kind) {
			case Kind::Null:
				out = nullptr;
				return true;
			case Kind::Boolean:
				out = value.boolean;
				return true;
			case Kind::Integer:
				out = value.integer;
				return true;
			case Kind::Float:
				out = value.real;
				return true;
			case Kind::Bytes:
				out = std::string(value.bytes);
				return true;
			case Kind::Opaque: {
				const auto* begin = reinterpret_cast<const uint8_t*>(
					value.bytes.data());
				out = nlohmann::json::from_msgpack(
					begin, begin + value.bytes.size(), true, false);
				return !out.is_discarded();
			}
		}
		return false;
	}

	static void deepMergeJson(nlohmann::json& target,
		const nlohmann::json& source) {
		for (const auto& [key, value] : source.items()) {
			auto existing = target.find(key);
			if (existing != target.end() && existing->is_object() &&
				value.is_object()) {
				deepMergeJson(*existing, value);
			} else {
				target[key] = value;
			}
		}
	}

	Outcome encodeJsonValue(const Value& value, Value& out) {
		nlohmann::json json;
		if (!valueToJson(value, json)) {
			return fail("encode_json: unsupported value");
		}
		const std::string text = json.dump();
		out = Value::ofBytes(_arena.store(text));
		return Outcome::Ok;
	}

	Outcome mergeFunction(const Value& target, const Value& source,
		const Value& deep, Value& out) {
		if (target.kind != Kind::Opaque ||
			target.opaque != MsgPackType::Map ||
			source.kind != Kind::Opaque ||
			source.opaque != MsgPackType::Map ||
			(deep.kind != Kind::Null && deep.kind != Kind::Boolean)) {
			return fail("merge: expected two objects and optional boolean deep");
		}
		if (deep.kind == Kind::Boolean && !deep.boolean) {
			return mergeValues(target, source, out);
		}
		nlohmann::json to;
		nlohmann::json from;
		if (!valueToJson(target, to) || !valueToJson(source, from) ||
			!to.is_object() || !from.is_object()) {
			return fail("merge: expected two objects");
		}
		deepMergeJson(to, from);
		return jsonValue(to, out);
	}

	Outcome replaceString(const Value& value, const Value& pattern,
		const Value& replacement, const Value& count, Value& out) {
		if (value.kind != Kind::Bytes || pattern.kind != Kind::Bytes ||
			replacement.kind != Kind::Bytes ||
			(count.kind != Kind::Null && count.kind != Kind::Integer)) {
			return fail("replace: expected strings and optional integer count");
		}
		int64_t remaining = count.kind == Kind::Null
			? -1 : count.integer;
		if (remaining == 0 || pattern.bytes.empty()) {
			out = value;
			return Outcome::Ok;
		}
		std::string result;
		size_t cursor = 0;
		size_t matches = 0;
		while (cursor <= value.bytes.size()) {
			const size_t position = value.bytes.find(pattern.bytes, cursor);
			if (position == std::string_view::npos ||
				(remaining > 0 && matches >= static_cast<size_t>(remaining))) {
				result.append(value.bytes.data() + cursor,
					value.bytes.size() - cursor);
				break;
			}
			result.append(value.bytes.data() + cursor, position - cursor);
			result.append(replacement.bytes.data(), replacement.bytes.size());
			cursor = position + pattern.bytes.size();
			++matches;
		}
		out = Value::ofBytes(_arena.store(result));
		return Outcome::Ok;
	}

	Outcome splitString(const Value& value, const Value& pattern,
		const Value& limit, Value& out) {
		if (value.kind != Kind::Bytes || pattern.kind != Kind::Bytes ||
			(limit.kind != Kind::Null && limit.kind != Kind::Integer)) {
			return fail("split: expected strings and optional integer limit");
		}
		const int64_t requested = limit.kind == Kind::Null
			? std::numeric_limits<int64_t>::max() : limit.integer;
		if (requested <= 0) {
			nlohmann::json empty = nlohmann::json::array();
			return jsonValue(empty, out);
		}
		if (pattern.bytes.empty()) {
			return fail("split: pattern must not be empty");
		}
		nlohmann::json pieces = nlohmann::json::array();
		size_t cursor = 0;
		int64_t remaining = requested;
		while (remaining > 1) {
			const size_t position = value.bytes.find(pattern.bytes, cursor);
			if (position == std::string_view::npos) {
				break;
			}
			pieces.push_back(std::string(
				value.bytes.substr(cursor, position - cursor)));
			cursor = position + pattern.bytes.size();
			--remaining;
		}
		pieces.push_back(std::string(value.bytes.substr(cursor)));
		return jsonValue(pieces, out);
	}

	Outcome joinArray(const Value& value, const Value& separator,
		Value& out) {
		if (value.kind != Kind::Opaque ||
			value.opaque != MsgPackType::Array ||
			(separator.kind != Kind::Null && separator.kind != Kind::Bytes)) {
			return fail("join: expected an array and optional string separator");
		}
		const std::string_view delim = separator.kind == Kind::Null
			? std::string_view() : separator.bytes;
		std::string result;
		bool first = true;
		bool valid = MsgPackWalker::forEachArray(value.bytes,
			[&](const MsgPackElement& element) {
				if (element.type != MsgPackType::String) {
					valid = false;
					return;
				}
				if (!first) {
					result.append(delim.data(), delim.size());
				}
				first = false;
				result.append(element.val.data(), element.val.size());
			});
		if (!valid) {
			return fail("join: all array items must be strings");
		}
		out = Value::ofBytes(_arena.store(result));
		return Outcome::Ok;
	}

	Outcome collectionJson(const Value& value, Fn function, Value& out) {
		if (value.kind != Kind::Opaque ||
			(function == Fn::Keys || function == Fn::Values) &&
				value.opaque != MsgPackType::Map) {
			return fail("collection function requires an object");
		}
		nlohmann::json result = nlohmann::json::array();
		bool valid = MsgPackWalker::forEachMap(value.bytes,
			[&](const MsgPackElement& element) {
				if (function == Fn::Keys) {
					result.push_back(std::string(element.key));
				} else {
					nlohmann::json child;
					if (!valueToJson(fromElement(element), child)) {
						valid = false;
						return;
					}
					result.push_back(std::move(child));
				}
			});
		if (!valid) {
			return fail("collection function received an invalid object");
		}
		return jsonValue(result, out);
	}

	Outcome appendArray(const Value& value, const Value& items,
		bool append_items, Value& out) {
		if (value.kind != Kind::Opaque ||
			value.opaque != MsgPackType::Array ||
			(append_items && (items.kind != Kind::Opaque ||
				items.opaque != MsgPackType::Array))) {
			return fail("array operation requires arrays");
		}
		nlohmann::json result;
		if (!valueToJson(value, result) || !result.is_array()) {
			return fail("array operation received an invalid array");
		}
		if (append_items) {
			nlohmann::json additions;
			if (!valueToJson(items, additions) || !additions.is_array()) {
				return fail("append requires an array of items");
			}
			for (auto& item : additions) {
				result.push_back(std::move(item));
			}
		} else {
			nlohmann::json item;
			if (!valueToJson(items, item)) {
				return fail("push received an invalid value");
			}
			result.push_back(std::move(item));
		}
		return jsonValue(result, out);
	}

	static bool compactEmpty(const nlohmann::json& value,
		bool nulls, bool strings, bool objects, bool arrays,
		bool nullish) {
		if (nullish && value.is_string()) {
			const auto text = value.get_ref<const std::string&>();
			if (text == "-" || text.empty() ||
				std::all_of(text.begin(), text.end(), [](char c) {
					return std::isspace(static_cast<unsigned char>(c));
				})) {
				return true;
			}
		}
		return (nulls && value.is_null()) ||
			(strings && value.is_string() &&
				value.get_ref<const std::string&>().empty()) ||
			(objects && value.is_object() && value.empty()) ||
			(arrays && value.is_array() && value.empty());
	}

	static void compactJson(nlohmann::json& value, bool recursive,
		bool nulls, bool strings, bool objects, bool arrays,
		bool nullish) {
		if (value.is_object()) {
			for (auto it = value.begin(); it != value.end();) {
				if (recursive) {
					compactJson(*it, recursive, nulls, strings, objects,
						arrays, nullish);
				}
				if (compactEmpty(*it, nulls, strings, objects, arrays,
					nullish)) {
					it = value.erase(it);
				} else {
					++it;
				}
			}
		} else if (value.is_array()) {
			nlohmann::json result = nlohmann::json::array();
			for (auto& item : value) {
				if (recursive) {
					compactJson(item, recursive, nulls, strings, objects,
						arrays, nullish);
				}
				if (!compactEmpty(item, nulls, strings, objects, arrays,
					nullish)) {
					result.push_back(std::move(item));
				}
			}
			value = std::move(result);
		}
	}

	static void flattenArrayJson(const nlohmann::json& value,
		nlohmann::json& output) {
		for (const auto& item : value) {
			if (item.is_array()) {
				flattenArrayJson(item, output);
			} else {
				output.push_back(item);
			}
		}
	}

	static void flattenObjectJson(const nlohmann::json& value,
		std::string_view prefix, std::string_view separator,
		const std::vector<std::string>& except, nlohmann::json& output) {
		for (const auto& [key, item] : value.items()) {
			const bool excluded = std::find(except.begin(), except.end(),
				key) != except.end();
			const std::string full = prefix.empty()
				? key : std::string(prefix) + std::string(separator) + key;
			if (item.is_object() && !excluded) {
				flattenObjectJson(item, full, separator, except, output);
			} else {
				output[full] = item;
			}
		}
	}

	Outcome compactValue(const Value& value, const std::array<Value, 6>& options,
		Value& out) {
		nlohmann::json result;
		if (!valueToJson(value, result) ||
			(!result.is_object() && !result.is_array())) {
			return fail("compact: expected an object or array");
		}
		const bool recursive = options[0].kind == Kind::Null
			? true : options[0].boolean;
		const bool nulls = options[1].kind == Kind::Null
			? true : options[1].boolean;
		const bool strings = options[2].kind == Kind::Null
			? true : options[2].boolean;
		const bool objects = options[3].kind == Kind::Null
			? true : options[3].boolean;
		const bool arrays = options[4].kind == Kind::Null
			? true : options[4].boolean;
		const bool nullish = options[5].kind == Kind::Null
			? false : options[5].boolean;
		for (const auto& option : options) {
			if (option.kind != Kind::Null &&
				option.kind != Kind::Boolean) {
				return fail("compact: options must be booleans");
			}
		}
		compactJson(result, recursive, nulls, strings, objects, arrays,
			nullish);
		return jsonValue(result, out);
	}

	Outcome flattenValue(const Value& value, const Value& separator,
		const Value& except, Value& out) {
		nlohmann::json input;
		if (!valueToJson(value, input) ||
			(!input.is_object() && !input.is_array())) {
			return fail("flatten: expected an object or array");
		}
		if (separator.kind != Kind::Null && separator.kind != Kind::Bytes) {
			return fail("flatten: separator must be a string");
		}
		const std::string_view delimiter = separator.kind == Kind::Null
			? std::string_view(".") : separator.bytes;
		std::vector<std::string> excluded;
		if (except.kind != Kind::Null) {
			if (except.kind != Kind::Opaque ||
				except.opaque != MsgPackType::Array) {
				return fail("flatten: except must be an array");
			}
			bool item_types_valid = true;
			const bool valid = MsgPackWalker::forEachArray(except.bytes,
				[&](const MsgPackElement& item) {
					if (item.type != MsgPackType::String) {
						item_types_valid = false;
						return;
					}
					excluded.emplace_back(item.val);
				});
			if (!valid || !item_types_valid) {
				return fail("flatten: except must contain strings");
			}
		}
		nlohmann::json result = input.is_array()
			? nlohmann::json::array() : nlohmann::json::object();
		if (input.is_array()) {
			flattenArrayJson(input, result);
		} else {
			flattenObjectJson(input, {}, delimiter, excluded, result);
		}
		return jsonValue(result, out);
	}

	__attribute__((noinline))
	Outcome call(const Node& node, Value& out) {
		Value arguments[MAX_FUNCTION_ARGS];
		for (uint32_t i = 0; i < node.count; ++i) {
			VRL_TRY(eval(_program.lists[node.first + i], arguments[i]));
		}
		const Value& value = arguments[0];
		switch (node.fn) {
			case Fn::ToInt: return toInteger(value, out);
			case Fn::ToFloat: return toFloat(value, out);
			case Fn::ToBool: return toBoolean(value, out);
			case Fn::ToString: return toText(value, out);
			case Fn::Int: return expect(value, Kind::Integer, out);
			case Fn::Float: return expect(value, Kind::Float, out);
			case Fn::Bool: return expect(value, Kind::Boolean, out);
			case Fn::String: return expect(value, Kind::Bytes, out);
			case Fn::IsNull:
				out = Value::ofBoolean(value.kind == Kind::Null);
				return Outcome::Ok;
			case Fn::IsString:
				out = Value::ofBoolean(value.kind == Kind::Bytes);
				return Outcome::Ok;
			case Fn::IsInteger:
				out = Value::ofBoolean(value.kind == Kind::Integer);
				return Outcome::Ok;
			case Fn::IsFloat:
				out = Value::ofBoolean(value.kind == Kind::Float);
				return Outcome::Ok;
			case Fn::IsBoolean:
				out = Value::ofBoolean(value.kind == Kind::Boolean);
				return Outcome::Ok;
			case Fn::IsArray:
				out = Value::ofBoolean(value.kind == Kind::Opaque &&
					value.opaque == MsgPackType::Array);
				return Outcome::Ok;
			case Fn::IsObject:
				out = Value::ofBoolean(value.kind == Kind::Opaque &&
					value.opaque == MsgPackType::Map);
				return Outcome::Ok;
			case Fn::IsNullish: {
				if (value.kind == Kind::Null) {
					out = Value::ofBoolean(true);
					return Outcome::Ok;
				}
				if (value.kind != Kind::Bytes) {
					out = Value::ofBoolean(false);
					return Outcome::Ok;
				}
				Value trimmed;
				VRL_TRY(stripWhitespace(value, trimmed));
				out = Value::ofBoolean(
					trimmed.bytes.empty() || trimmed.bytes == "-");
				return Outcome::Ok;
			}
			case Fn::IsEmpty:
				return isEmptyValue(value, out);
			case Fn::Object:
				if (value.kind != Kind::Opaque ||
					value.opaque != MsgPackType::Map) {
					return fail("object: expected a map");
				}
				out = value;
				return Outcome::Ok;
			case Fn::Array:
				if (value.kind != Kind::Opaque ||
					value.opaque != MsgPackType::Array) {
					return fail("array: expected an array");
				}
				out = value;
				return Outcome::Ok;
			case Fn::Downcase:
			case Fn::Upcase:
				if (value.kind != Kind::Bytes) {
					return fail("expected a string");
				}
				out = Value::ofBytes(node.fn == Fn::Downcase
					? mapCase(value.bytes, lowerAscii)
					: mapCase(value.bytes, upperAscii));
				return Outcome::Ok;
			case Fn::Contains:
			case Fn::StartsWith:
			case Fn::EndsWith: {
				const Value& needle = arguments[1];
				bool case_sensitive = true;
				if (node.count == 3 &&
					arguments[2].kind != Kind::Null) {
					if (arguments[2].kind != Kind::Boolean) {
						return fail("case_sensitive must be a boolean");
					}
					case_sensitive = arguments[2].boolean;
				}
				if (value.kind != Kind::Bytes || needle.kind != Kind::Bytes) {
					return fail("expected a string");
				}
				out = Value::ofBoolean(
					matches(node.fn, value.bytes, needle.bytes, case_sensitive));
				return Outcome::Ok;
			}
			case Fn::Length:
				return lengthValue(value, out);
			case Fn::Strlen: {
				if (value.kind != Kind::Bytes) {
					return fail("expected a string");
				}
				size_t size = value.bytes.size();
				if (node.fn == Fn::Strlen) {
					size = static_cast<size_t>(std::count_if(
						value.bytes.begin(), value.bytes.end(), [](char c) {
							return (static_cast<unsigned char>(c) & 0xC0) != 0x80;
						}));
				}
				out = Value::ofInteger(static_cast<int64_t>(size));
				return Outcome::Ok;
			}
			case Fn::StripWhitespace:
				return stripWhitespace(value, out);
			case Fn::Slice: {
				const bool has_end = node.count > 2 &&
					arguments[2].kind != Kind::Null;
				return stringSlice(value, arguments[1],
					arguments[2], has_end, out);
			}
			case Fn::Truncate: {
				const Value suffix = node.count > 2 &&
					arguments[2].kind != Kind::Null
					? arguments[2] : Value::ofBytes({});
				return truncateString(value, arguments[1], suffix, out);
			}
			case Fn::Get:
				return dynamicGet(value, arguments[1], out);
			case Fn::Includes:
				return includesValue(value, arguments[1], out);
			case Fn::Find: {
				const Value from = node.count > 2 &&
					arguments[2].kind != Kind::Null
					? arguments[2] : Value::ofInteger(0);
				return findString(value, arguments[1], from, out);
			}
			case Fn::Abs:
				if (value.kind == Kind::Integer) {
					if (value.integer == std::numeric_limits<int64_t>::min()) {
						return fail("abs: integer overflow");
					}
					out = Value::ofInteger(
						value.integer < 0 ? -value.integer : value.integer);
					return Outcome::Ok;
				}
				if (value.kind == Kind::Float) {
					out = Value::ofFloat(std::fabs(value.real));
					return Outcome::Ok;
				}
				return fail("abs: expected a number");
			case Fn::Ceil:
			case Fn::Floor:
			case Fn::Round:
				return roundNumber(node.fn, value,
					node.count > 1 ? arguments[1] : Value(), out);
			case Fn::Mod:
				return modulo(value, arguments[1], out);
			case Fn::ParseInt:
				return parseIntegerValue(value,
					node.count > 1 ? arguments[1] : Value(), out);
			case Fn::ParseJson: {
				if (value.kind != Kind::Bytes) {
					return fail("parse_json: expected a string");
				}
				try {
					const auto parsed = nlohmann::json::parse(
						std::string(value.bytes));
					return jsonValue(parsed, out);
				} catch (const std::exception& error) {
					return fail(fmt::format(
						"parse_json: {}", error.what()));
				}
			}
			case Fn::ParseKeyValue: {
				if (value.kind != Kind::Bytes) {
					return fail("parse_key_value: expected a string");
				}
				std::string_view key_value_delimiter = "=";
				std::string_view field_delimiter = " ";
				std::string_view whitespace = "lenient";
				bool accept_standalone_key = true;
				auto stringArgument = [&](size_t index, const char* name,
					std::string_view& target) -> Outcome {
					if (node.count <= index ||
						arguments[index].kind == Kind::Null) {
						return Outcome::Ok;
					}
					if (arguments[index].kind != Kind::Bytes) {
						return fail(fmt::format(
							"parse_key_value: {} must be a string", name));
					}
					target = arguments[index].bytes;
					return Outcome::Ok;
				};
				VRL_TRY(stringArgument(
					1, "key_value_delimiter", key_value_delimiter));
				VRL_TRY(stringArgument(2, "field_delimiter", field_delimiter));
				VRL_TRY(stringArgument(3, "whitespace", whitespace));
				if (node.count > 4 &&
					arguments[4].kind != Kind::Null) {
					if (arguments[4].kind != Kind::Boolean) {
						return fail(
							"parse_key_value: accept_standalone_key must be a boolean");
					}
					accept_standalone_key = arguments[4].boolean;
				}
				try {
					const auto parsed = parseKeyValueText(value.bytes,
						key_value_delimiter, field_delimiter, whitespace,
						accept_standalone_key);
					return jsonValue(parsed, out);
				} catch (const std::exception& error) {
					return fail(fmt::format(
						"parse_key_value: {}", error.what()));
				}
			}
			case Fn::EncodeJson:
				return encodeJsonValue(value, out);
			case Fn::MergeFunction:
				return mergeFunction(value, arguments[1],
					node.count > 2 ? arguments[2] : Value(), out);
			case Fn::Replace:
				return replaceString(value, arguments[1], arguments[2],
					node.count > 3 ? arguments[3] : Value(), out);
			case Fn::Split:
				return splitString(value, arguments[1],
					node.count > 2 ? arguments[2] : Value(), out);
			case Fn::Join:
				return joinArray(value,
					node.count > 1 ? arguments[1] : Value(), out);
			case Fn::Keys:
			case Fn::Values:
				return collectionJson(value, node.fn, out);
			case Fn::Push:
				return appendArray(value, arguments[1], false, out);
			case Fn::Append:
				return appendArray(value, arguments[1], true, out);
			case Fn::Compact: {
				std::array<Value, 6> options;
				for (size_t i = 0; i < options.size(); ++i) {
					options[i] = node.count > i + 1
						? arguments[i + 1] : Value();
				}
				return compactValue(value, options, out);
			}
			case Fn::Flatten:
				return flattenValue(value,
					node.count > 1 ? arguments[1] : Value(),
					node.count > 2 ? arguments[2] : Value(), out);
			case Fn::ParseRegex: {
				if (value.kind != Kind::Bytes ||
					arguments[1].kind != Kind::Bytes ||
					(node.count > 2 &&
						arguments[2].kind != Kind::Null &&
						arguments[2].kind != Kind::Boolean)) {
					return fail("parse_regex: expected string, pattern, and boolean");
				}
				const bool numeric_groups = node.count > 2 &&
					arguments[2].kind == Kind::Boolean &&
					arguments[2].boolean;
				try {
					const auto parsed = parseRegexText(
						value.bytes, arguments[1].bytes, numeric_groups);
					return jsonValue(parsed, out);
				} catch (const std::regex_error& error) {
					return fail(fmt::format(
						"parse_regex: invalid pattern: {}", error.what()));
				} catch (const std::exception& error) {
					return fail(fmt::format(
						"parse_regex: {}", error.what()));
				}
			}
			case Fn::ParseSyslog:
				if (value.kind != Kind::Bytes) {
					return fail("parse_syslog: expected a string");
				}
				try {
					return jsonValue(parseSyslogText(value.bytes), out);
				} catch (const std::exception& error) {
					return fail(error.what());
				}
			default:
				return fail("invalid function");
		}
	}

	Outcome jsonValue(const nlohmann::json& value, Value& out) {
		if (value.is_null()) {
			out.setNull();
			return Outcome::Ok;
		}
		if (value.is_boolean()) {
			out.setBoolean(value.get<bool>());
			return Outcome::Ok;
		}
		if (value.is_number_unsigned()) {
			const auto number = value.get<uint64_t>();
			if (number > static_cast<uint64_t>(
					std::numeric_limits<int64_t>::max())) {
				return fail("parsed JSON integer is out of range");
			}
			out.setInteger(static_cast<int64_t>(number));
			return Outcome::Ok;
		}
		if (value.is_number_integer()) {
			out.setInteger(value.get<int64_t>());
			return Outcome::Ok;
		}
		if (value.is_number_float()) {
			out = Value::ofFloat(value.get<double>());
			return Outcome::Ok;
		}
		if (value.is_string()) {
			out = Value::ofBytes(_arena.store(
				value.get_ref<const std::string&>()));
			return Outcome::Ok;
		}
		if (!value.is_object() && !value.is_array()) {
			return fail("parsed JSON has an unsupported value type");
		}
		std::string encoded;
		try {
			appendJsonMsgPack(value, encoded);
		} catch (const std::exception& error) {
			return fail(fmt::format(
				"could not encode parsed JSON: {}", error.what()));
		}
		out.kind = Kind::Opaque;
		out.opaque = value.is_object() ? MsgPackType::Map : MsgPackType::Array;
		out.bytes = _arena.store(encoded);
		return Outcome::Ok;
	}

	Outcome expect(const Value& value, Kind kind, Value& out) {
		if (value.kind != kind) {
			return fail("the value does not have the asserted type");
		}
		out = value;
		return Outcome::Ok;
	}

	static bool matches(Fn fn, std::string_view value, std::string_view needle,
		bool case_sensitive) {
		if (needle.size() > value.size()) {
			return false;
		}
		if (fn == Fn::Contains) {
			return case_sensitive
				? value.find(needle) != std::string_view::npos
				: containsFold(value, needle);
		}
		const auto part = fn == Fn::StartsWith
			? value.substr(0, needle.size())
			: value.substr(value.size() - needle.size());
		return case_sensitive ? part == needle : equalsFold(part, needle);
	}
};

#undef VRL_TRY

std::unique_ptr<Program::Impl> parse(std::string_view source, bool read_only) {
	auto impl = std::make_unique<Program::Impl>();
	impl->read_only = read_only;
	impl->root = Parser(source, *impl).program();
	if (read_only && impl->nodes[impl->root].type == StaticType::Other) {
		throw CompileError("VRL conditions must return a boolean");
	}
	return impl;
}

} // namespace

std::string formatFloat(double value) {
	char buffer[FLOAT_TEXT_BYTES];
	return std::string(buffer, formatFloatInto(buffer, sizeof(buffer), value));
}

Program::Program() noexcept = default;
Program::Program(Program&&) noexcept = default;
Program& Program::operator=(Program&&) noexcept = default;
Program::~Program() = default;

Program Program::compile(std::string_view source) {
	Program program;
	program._impl = parse(source, false);
	return program;
}

Program Program::compileCondition(std::string_view source) {
	Program program;
	program._impl = parse(source, true);
	return program;
}

Program Program::conditionFromJson(const nlohmann::json& condition) {
	if (condition.is_string()) {
		return compileCondition(
			std::string_view(condition.get_ref<const std::string&>()));
	}
	if (!condition.is_object()) {
		throw CompileError("condition must be a VRL string or an object");
	}
	auto type = condition.find("type");
	if (type != condition.end()) {
		if (!type->is_string() ||
			type->get_ref<const std::string&>() != "vrl") {
			throw CompileError(fmt::format(
				"condition type {} is not supported; use \"vrl\"",
				type->dump()));
		}
		auto source = condition.find("source");
		if (source == condition.end() || !source->is_string()) {
			throw CompileError("a vrl condition requires a string 'source'");
		}
		return compileCondition(
			std::string_view(source->get_ref<const std::string&>()));
	}
	Program program;
	program._impl = std::make_unique<Impl>();
	program._impl->read_only = true;
	program._impl->root = PredicateBuilder(*program._impl).build(condition);
	return program;
}

bool Program::check(const StackLogFrame& frame, Arena& arena) const {
	Value result;
	_impl->error = nullptr;
	if (_impl->read_only) {
		// A read-only program has no node that writes to the frame.
		Exec exec(*_impl, const_cast<StackLogFrame&>(frame), arena);
		return exec.eval(_impl->root, result) == Outcome::Ok &&
			result.kind == Kind::Boolean && result.boolean;
	}
	StackLogFrame copy = frame;
	Exec exec(*_impl, copy, arena);
	return exec.eval(_impl->root, result) == Outcome::Ok &&
		result.kind == Kind::Boolean && result.boolean;
}

Outcome Program::run(StackLogFrame& frame, Arena& arena) const {
	Value result;
	_impl->error = nullptr;
	return Exec(*_impl, frame, arena).eval(_impl->root, result);
}

const char* Program::lastError() const noexcept {
	return _impl ? _impl->error : nullptr;
}

} // namespace RapidIngestor::Vrl
