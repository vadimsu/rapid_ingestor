#pragma once

#include <seastar/net/api.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/scattered_message.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/when_all.hh>
#include <deque>
#include <exception>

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

	seastar::future<> send(seastar::sstring buffer) {
		seastar::scattered_message<char> message;
		message.append(std::move(buffer));
		return send(std::move(message));
	}

	seastar::future<> send(seastar::scattered_message<char> message) {
		if (_dead) {
			return seastar::make_exception_future<>(
				std::runtime_error("sink connection is closed"));
		}
		_queue.push_back(std::move(message));
		if (!_transmitting) {
			_transmitting = true;
			_tx_finished = transmit();
		}
		return seastar::make_ready_future<>();
	}

	seastar::future<> flush() {
		auto tx = std::move(_tx_finished);
		_tx_finished = seastar::make_ready_future<>();
		return std::move(tx);
	}

	seastar::future<> close() {
		if (_closed) {
			return seastar::make_ready_future<>();
		}
		_closed = true;
		_dead = true;
		auto tx = std::move(_tx_finished);
		_tx_finished = seastar::make_ready_future<>();
		return closeStreams(std::move(tx));
	}

private:
	seastar::future<> closeStreams(seastar::future<> tx) {
		std::exception_ptr error;
		// Abort pending reads and writes immediately. Closing the stream
		// wrappers alone may wait for an operation that is blocked on the
		// peer, preventing timeout recovery.
		_socket.shutdown_input();
		_socket.shutdown_output();
		try {
			// Close the streams before waiting for a pending transmit. A
			// blocked output flush must be interrupted by socket shutdown;
			// waiting for it first can deadlock connection recovery.
			co_await _input.close();
		} catch (...) {
			error = std::current_exception();
		}
		try {
			co_await _output.close();
		} catch (...) {
			if (!error) error = std::current_exception();
		}
		try {
			co_await std::move(tx);
		} catch (...) {
			if (!error) error = std::current_exception();
		}
		if (error) {
			std::rethrow_exception(error);
		}
	}

	seastar::future<> transmit() {
		try {
			for (;;) {
				while (!_queue.empty()) {
					auto message = std::move(_queue.front());
					_queue.pop_front();
					co_await _output.write(std::move(message));
				}
				co_await _output.flush();
				if (_queue.empty()) {
					break;
				}
			}
			_transmitting = false;
		} catch (...) {
			_queue.clear();
			_transmitting = false;
			_dead = true;
			throw;
		}
	}

	seastar::connected_socket _socket;
	seastar::input_stream<char> _input;
	seastar::output_stream<char> _output;
	std::deque<seastar::scattered_message<char>> _queue;
	seastar::future<> _tx_finished = seastar::make_ready_future<>();
	bool _transmitting = false;
	bool _dead = false;
	bool _closed = false;
};

class SinkConnectionTransport {
public:
	virtual ~SinkConnectionTransport() = default;
	virtual seastar::future<seastar::lw_shared_ptr<SinkConnection>> connect() = 0;
};

} // namespace RapidIngestor
