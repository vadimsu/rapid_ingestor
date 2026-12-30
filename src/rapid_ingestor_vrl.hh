#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "nlohmann/json_fwd.hpp"

#include "rapid_ingestor_message_parser.hh"

// A compiled subset of the Vector Remap Language (VRL), evaluated directly
// against a StackLogFrame.
//
// Values read from a record stay string_views into the record's own storage.
// Only values a program creates (converted numbers, concatenated or
// case-folded strings, parsed maps and arrays) are written to an Arena, so
// scalar evaluation does not allocate once the arena has grown to its working
// size. Parsing functions use temporary decoder storage before copying their
// result into the arena.
namespace RapidIngestor::Vrl {

// Bump allocator for values created while handling one record. Memory stays
// valid until reset(); blocks are kept and reused across records.
class Arena {
public:
	char* allocate(size_t size);
	std::string_view store(std::string_view value);
	void reset() noexcept {
		_block = 0;
		_offset = 0;
		if (!_large.empty()) {
			_large.clear();
		}
	}

private:
	static constexpr size_t ARENA_BLOCK_BYTES = 4096;
	std::vector<std::unique_ptr<char[]>> _blocks;
	std::vector<std::unique_ptr<char[]>> _large;
	size_t _block = 0;
	size_t _offset = 0;
};

struct CompileError : std::invalid_argument {
	using std::invalid_argument::invalid_argument;
};

enum class Outcome : uint8_t { Ok, Error, Abort };

// Shortest decimal representation without an exponent, matching how VRL
// renders floats as strings ("1.5", "1", "0.13").
std::string formatFloat(double value);

class Program {
public:
	Program() noexcept;
	Program(Program&&) noexcept;
	Program& operator=(Program&&) noexcept;
	~Program();

	// A remap program: may assign and delete top-level fields.
	static Program compile(std::string_view source);
	// A read-only boolean expression.
	static Program compileCondition(std::string_view source);
	// A VRL string, Vector's {"type": "vrl", "source": "..."} form, or a
	// declarative predicate object ({"field": ..., "equals": ...}, "all",
	// "any", "not").
	static Program conditionFromJson(const nlohmann::json& condition);

	// True only when the program completes and yields boolean true. Runtime
	// errors and non-boolean results are false, as in Vector.
	bool check(const StackLogFrame& frame, Arena& arena) const;

	// Runs against `frame` in place. On Error or Abort the frame may be
	// partially modified; callers that need the original must keep a copy.
	// Field views written to `frame` point into the input record, the
	// program, or `arena`.
	Outcome run(StackLogFrame& frame, Arena& arena) const;

	// Reason for the most recent Outcome::Error, or nullptr.
	const char* lastError() const noexcept;

	explicit operator bool() const noexcept { return static_cast<bool>(_impl); }

	struct Impl;

private:
	std::unique_ptr<Impl> _impl;
};

} // namespace RapidIngestor::Vrl
