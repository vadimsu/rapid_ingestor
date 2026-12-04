#pragma once

#include <vector>
#include <algorithm>
#include <seastar/core/seastar.hh>
#include "seastar/net/api.hh"
#include <seastar/net/inet_address.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/sleep.hh>
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <netinet/tcp.h>
#include <linux/net_tstamp.h>
#include <chrono>

namespace RapidIngestor{

class InputSizeLimit {
public:
	explicit InputSizeLimit(size_t max_bytes) : _max_bytes(max_bytes) {}

	void accept(size_t bytes) {
		if (_max_bytes && (_received_bytes > _max_bytes ||
			bytes > _max_bytes - _received_bytes)) {
			throw std::length_error("input size limit exceeded");
		}
		_received_bytes += bytes;
	}

private:
	size_t _max_bytes;
	size_t _received_bytes = 0;
};

class InputAdmission {
public:
	InputAdmission(size_t max_connections, size_t rate_limit, size_t burst)
		: _max_connections(max_connections), _rate_limit(rate_limit),
		  _burst(burst ? burst : rate_limit), _tokens(_burst),
		  _last_refill(std::chrono::steady_clock::now()) {}

	bool try_acquire() {
		if (_max_connections && _active_connections >= _max_connections) {
			return false;
		}
		++_active_connections;
		return true;
	}

	void release() {
		if (_active_connections) {
			--_active_connections;
		}
	}

	seastar::future<> consume(size_t bytes) {
		if (!_rate_limit || !bytes) {
			co_return;
		}
		while (bytes) {
			refill();
			auto amount = std::min(bytes, _burst);
			if (_tokens >= amount) {
				_tokens -= amount;
				bytes -= amount;
				continue;
			}
			auto missing = amount - _tokens;
			auto micros = std::max<size_t>(1,
				(missing * 1000000ull + _rate_limit - 1) / _rate_limit);
			co_await seastar::sleep(std::chrono::microseconds(micros));
		}
	}

private:
	void refill() {
		auto now = std::chrono::steady_clock::now();
		auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
			now - _last_refill).count();
		if (elapsed <= 0) return;
		auto added = (static_cast<size_t>(elapsed) * _rate_limit) /
			static_cast<size_t>(1000000);
		_tokens = std::min(_burst, _tokens + added);
		_last_refill = now;
	}

	size_t _max_connections;
	size_t _rate_limit;
	size_t _burst;
	size_t _tokens;
	size_t _active_connections = 0;
	std::chrono::steady_clock::time_point _last_refill;
};

	class Connection : public seastar::enable_lw_shared_from_this<Connection> {
		public:
			Connection(seastar::connected_socket fd, seastar::socket_address addr,
				bool low_latency = false, bool secure = false,
				size_t max_input_bytes = 64ull * 1024 * 1024,
				seastar::shared_ptr<InputAdmission> admission = {})
				: _fd(std::move(fd)), _addr(addr), _input_limit(max_input_bytes),
				  _admission(std::move(admission)), _in(_fd.input([]{
																	seastar::connected_socket_input_stream_config csisc;
																	csisc.buffer_size     = 128 * 1024;
																	csisc.min_buffer_size = 128 * 1024;
																	csisc.max_buffer_size = 128 * 1024;
																	return csisc;
																	}())), _out(_fd.output()) {
				if (secure) {
					return;
				}
//				int size = 1024*1024*100;
//				int size = 65535;
//				_fd.set_sockopt(SOL_SOCKET, SO_RCVBUF, (const void*) &size, sizeof(size));
//				_fd.set_sockopt(SOL_SOCKET, SO_SNDBUF, (const void*) &size, sizeof(size));
				int opt = low_latency ? 1 : 4096;
				_fd.set_sockopt(SOL_SOCKET, SO_RCVLOWAT, (const void*) &opt, sizeof(opt));
				opt = 1;
				_fd.set_sockopt(IPPROTO_TCP, TCP_QUICKACK, (const void*) &opt, sizeof(opt));
				opt = 1;
				_fd.set_sockopt(IPPROTO_TCP, TCP_NODELAY, (const void*) &opt, sizeof(opt));
				int flags = SOF_TIMESTAMPING_RX_HARDWARE | SOF_TIMESTAMPING_RX_SOFTWARE | SOF_TIMESTAMPING_SOFTWARE;

				_fd.set_sockopt(SOL_SOCKET, SO_TIMESTAMPING, &flags, sizeof(flags));
			}
			~Connection(){
//				fmt::print("{} {}\n",__func__,__LINE__);
				if (_admission && _admission_acquired) _admission->release();
			}
			seastar::future<seastar::temporary_buffer<char>> receive(){
				if (_in.eof()){
					co_return seastar::temporary_buffer<char>();
				}
				auto buf = co_await  _in.read();
				_input_limit.accept(buf.size());
				if (_admission) co_await _admission->consume(buf.size());
				co_return buf;
			}
			seastar::future<> send(const char * buf, size_t len){
				return _out.write(buf, len);
			}
			seastar::future<> flush() {
				return _out.flush();
			}
			void shutdown() {
				_fd.shutdown_input();
				_fd.shutdown_output();
			}
			bool isAlive() { return !_in.eof(); }
			seastar::future<> stop() {
				auto in_fut = _in.close();
				auto out_fut = _out.close();
				std::vector<seastar::future<>> futs;
				futs.push_back(std::move(in_fut));
				futs.push_back(std::move(out_fut));
				return seastar::when_all(futs.begin(), futs.end()).then([this] (auto fs){
					return seastar::make_ready_future<>();
				});
			}
		private:
			seastar::connected_socket _fd;
			seastar::socket_address _addr;
			seastar::input_stream<char> _in;
			seastar::output_stream<char> _out;
			InputSizeLimit _input_limit;
			seastar::shared_ptr<InputAdmission> _admission;
			bool _admission_acquired = true;
	};
}
