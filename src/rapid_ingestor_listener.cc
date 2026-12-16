#include "rapid_ingestor_connection.hh"
#include "rapid_ingestor_unix_af_helper.hh"
#include "rapid_ingestor_tcp_af_helper.hh"
#include "rapid_ingestor_tls_af_helper.hh"
#include "rapid_ingestor_otel.hh"
#include "rapid_ingestor_forward_protocol.hh"
#include "rapid_ingestor_listener.hh"

namespace RapidIngestor {

namespace {

uint64_t spillSourceIdentity(std::string_view source_id,
	std::string_view protocol, uint16_t port) {
	uint64_t hash = 1469598103934665603ull;
	auto add = [&hash](std::string_view value) {
		for (unsigned char c : value) {
			hash ^= c;
			hash *= 1099511628211ull;
		}
	};
	add(source_id);
	add(protocol);
	add(std::to_string(port));
	return hash;
}

}

seastar::future<> Listener::listen(seastar::sstring ip, uint16_t port,
	std::vector<Sink> sinks, PipelineGraph graph,
	seastar::sstring source_id, seastar::sstring protocol_type,
	seastar::sstring key, seastar::sstring cert, seastar::sstring trusted,
	size_t max_input_bytes, size_t max_connections,
	size_t rate_limit_bytes_per_second, size_t rate_limit_burst_bytes,
	const InternalMetricsSource* metrics_source,
	ComponentMetricsRegistry* component_metrics) {
	const auto metrics_source_id = source_id;
	try {
		const auto source_identity = spillSourceIdentity(source_id, protocol_type, port);
		for (auto& sink : sinks) {
			if (!sink.spill_path.empty()) {
				sink.spill_path = fmt::format(
					"{}.source{:016x}", sink.spill_path, source_identity);
			}
		}
		if (component_metrics) {
			_router = seastar::make_lw_shared<PipelineRouter>(
				std::move(sinks), std::move(graph), std::move(source_id),
				metrics_source, *component_metrics);
		} else {
			_router = seastar::make_lw_shared<PipelineRouter>(
				std::move(sinks), std::move(graph), std::move(source_id),
				metrics_source);
		}
	} catch (...) {
		fmt::print(stderr, "pipeline router construction failed for {}:{} ({})\n",
			ip, port, protocol_type);
		throw;
	}
	auto* source_metrics = component_metrics
		? component_metrics->handle(metrics_source_id) : nullptr;
	try {
		co_await _router->start();
	} catch (const std::exception& e) {
		fmt::print(stderr, "pipeline sink startup failed for {}:{} ({}): {}\n",
			ip, port, protocol_type, e.what());
		throw;
	} catch (...) {
		fmt::print(stderr, "pipeline sink startup failed for {}:{} ({}) "
			"with a non-standard exception\n", ip, port, protocol_type);
		throw;
	}
	_admission = seastar::make_shared<InputAdmission>(
		max_connections, rate_limit_bytes_per_second, rate_limit_burst_bytes);
	bool secure = false;
	if (port == 0) {
		fmt::print("removing unix domain socket file {}\n", ip);
		seastar::remove_file(fmt::format("{}", ip));
		_afHelper = seastar::make_shared<RapidIngestor::UnixAfHelper>(ip, port);
	} else {
		seastar::shared_ptr<seastar::tls::server_credentials> credentials;
		if (!key.empty() || !cert.empty() || !trusted.empty()) {
			if (key.empty() || cert.empty()) {
				throw std::invalid_argument(
					"TLS requires both certificate and private key");
			}
			credentials = seastar::make_shared<
				seastar::tls::server_credentials>();
			co_await credentials->set_x509_key_file(
				cert, key, seastar::tls::x509_crt_format::PEM);
			if (!trusted.empty()) {
				co_await credentials->set_x509_trust_file(
					trusted, seastar::tls::x509_crt_format::PEM);
				credentials->set_client_auth(
					seastar::tls::client_auth::REQUIRE);
			}
		}
		secure = static_cast<bool>(credentials);
		if (credentials) {
			_afHelper = seastar::make_shared<RapidIngestor::TlsAfHelper>(
				ip, port, std::move(credentials));
		} else {
			_afHelper = seastar::make_shared<RapidIngestor::TcpAfHelper>(
				ip, port);
		}
	}
	co_await seastar::do_until([this] {
		return false;
	}, [this, protocol_type, secure, max_input_bytes, source_metrics] {
		return _afHelper->accept().then(
			[this, protocol_type, secure, max_input_bytes, source_metrics] (auto ar) mutable {
				seastar::connected_socket fd = std::move(ar.connection);
				seastar::socket_address addr = std::move(ar.remote_address);
				if (!_admission->try_acquire()) {
					fd.shutdown_input();
					fd.shutdown_output();
					return seastar::make_ready_future<>();
				}
				seastar::shared_ptr<IProtocol> protocol;
				if (protocol_type == "forward") {
					protocol = seastar::make_shared<ForwardProtocol>(addr);
				} else if (protocol_type == "otel") {
					protocol = seastar::make_shared<OtelProtocol>(addr);
				}
				protocol->setMetrics(source_metrics);
//				fmt::print("Protocol type {}\n", protocol_type);
				auto conn = seastar::make_lw_shared<Connection>(
					std::move(fd), addr, protocol_type == "otel", secure,
					_admission ? max_input_bytes : 0, _admission);
				if (_router) {
					auto router = _router;
					protocol->setSink(
						[router] (std::string_view tag, const StackLogFrame& frame) {
							router->add(tag, frame);
						});
					protocol->setBackpressure(
						[router] { return router->isOverloaded(); },
						[router] { return router->waitForCapacity(); });
				}
				_protocols.emplace(protocol->getAddress(), protocol);
				protocol->onAccepted(conn, this).then(
					[this] (RapidIngestorStats stats) {
						_stats += stats;
						return seastar::make_ready_future<>();
					}).handle_exception(
						[this, protocol, addr](std::exception_ptr ep) {
							try {
								std::rethrow_exception(ep);
							} catch (const std::exception& e) {
								fmt::print(stderr,
									"protocol failed for {} after connection "
									"acceptance: {}\n", addr, e.what());
							} catch (...) {
								fmt::print(stderr,
									"protocol failed for {} after connection "
									"acceptance: non-standard exception\n", addr);
							}
							return protocol->stop().handle_exception(
								[this, protocol](std::exception_ptr) {
									_protocols.erase(protocol->getAddress());
									return seastar::make_ready_future<>();
								}).then([this, protocol] {
									_protocols.erase(protocol->getAddress());
									return seastar::make_ready_future<>();
								});
						});
				return seastar::make_ready_future<>();
			});
	});
}

seastar::future<> Listener::onProtocolDone(
	seastar::shared_ptr<IProtocol> protocol) {
	return protocol->stop().then([this, protocol] {
		_protocols.erase(protocol->getAddress());
		return seastar::make_ready_future<>();
	});
}

seastar::future<> Listener::stop() {
	for (auto& [address, protocol] : _protocols) {
		try {
			co_await protocol->stop();
		} catch (...) {
			fmt::print(stderr, "protocol shutdown failed for {}\n", address);
		}
	}
	_protocols.clear();
	if (_router) {
		co_await _router->stop();
		_router = {};
	}
	co_return;
}

RapidIngestorStats Listener::getStats() {
	RapidIngestorStats current_stats;
	for (auto& protocol : _protocols) {
		current_stats += protocol.second->getStats();
	}
	current_stats.rowsInserted = _router ? _router->rowsInserted() : 0;
	current_stats.bufferedRows = _router ? _router->bufferedRows() : 0;
	return _stats + current_stats;
}

} // namespace RapidIngestor
