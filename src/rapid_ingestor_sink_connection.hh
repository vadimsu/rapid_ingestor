#pragma once

#include <seastar/net/api.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/when_all.hh>

namespace RapidIngestor {

// Transport used by sinks.  Protocol implementations (for example the
// ClickHouse native protocol) only see a connected socket and do not own
// address or TLS configuration.
class SinkConnection {
public:
	explicit SinkConnection(seastar::connected_socket socket)
		: _socket(std::move(socket)), _input(_socket.input()),
		  _output(_socket.output()) {}

	seastar::input_stream<char>& input() { return _input; }
	seastar::output_stream<char>& output() { return _output; }

	seastar::future<> close() {
		auto input = _input.close();
		auto output = _output.close();
		return seastar::when_all_succeed(std::move(input), std::move(output))
			.then([](auto) {});
	}

private:
	seastar::connected_socket _socket;
	seastar::input_stream<char> _input;
	seastar::output_stream<char> _output;
};

class SinkConnectionTransport {
public:
	virtual ~SinkConnectionTransport() = default;
	virtual seastar::future<seastar::lw_shared_ptr<SinkConnection>> connect() = 0;
};

} // namespace RapidIngestor
