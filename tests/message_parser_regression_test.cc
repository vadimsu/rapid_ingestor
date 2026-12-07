#include <iostream>
#include <string>

#include "src/rapid_ingestor_message_parser.hh"

int main() {
	using namespace RapidIngestor;

	{
		// 0xc1 is a reserved MessagePack token. It must be classified as a
		// fatal malformed message rather than escape from the parser.
		std::string malformed{static_cast<char>(0xc1)};
		ProtocolEngine engine;
		engine.append(seastar::temporary_buffer<char>(
			malformed.data(), malformed.size()));
		if (engine.process_incoming_packet() != -1) {
			std::cerr << "expected malformed token to be rejected safely\n";
			return 1;
		}
	}

	{
		// A truncated valid prefix is incomplete, not malformed. The caller
		// must retain it and wait for the next network buffer.
		std::string partial{
			static_cast<char>(0x92), static_cast<char>(0xa1), 't'};
		ProtocolEngine engine;
		engine.append(seastar::temporary_buffer<char>(
			partial.data(), partial.size()));
		if (engine.process_incoming_packet() != 1) {
			std::cerr << "expected truncated message to request more data\n";
			return 1;
		}
	}

	{
		// A declared tag larger than the protocol limit is rejected before
		// the parser attempts to buffer or interpret the payload.
		std::string oversized_tag{
			static_cast<char>(0x92), static_cast<char>(0xdb),
			static_cast<char>(0x00), static_cast<char>(0x10),
			static_cast<char>(0x00), static_cast<char>(0x01)};
		ProtocolEngine engine;
		engine.append(seastar::temporary_buffer<char>(
			oversized_tag.data(), oversized_tag.size()));
		if (engine.process_incoming_packet() != -1) {
			std::cerr << "expected oversized tag to be rejected\n";
			return 1;
		}
	}

	std::cout << "parser regression checks passed\n";
	return 0;
}
