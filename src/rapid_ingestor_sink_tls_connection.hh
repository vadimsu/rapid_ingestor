#pragma once

#include "rapid_ingestor_sink_connection.hh"
#include <seastar/net/inet_address.hh>
#include <seastar/net/tls.hh>

namespace RapidIngestor {

class SinkTlsConnection : public SinkConnectionTransport {
public:
	SinkTlsConnection(seastar::sstring host, uint16_t port, seastar::sstring ca,
		seastar::sstring cert, seastar::sstring key, seastar::sstring server_name)
		: _host(std::move(host)), _ca(std::move(ca)), _cert(std::move(cert)),
		  _key(std::move(key)), _server_name(std::move(server_name)),
		  _address(seastar::socket_address(seastar::ipv4_addr(
			std::string(_host.data(), _host.size()), port))) {}

	seastar::future<seastar::lw_shared_ptr<SinkConnection>> connect() override {
		if (_cert.empty() != _key.empty()) {
			throw std::invalid_argument(
				"ClickHouse TLS certificate and key must be provided together");
		}
		auto credentials = seastar::make_shared<
			seastar::tls::certificate_credentials>();
		if (_ca.empty()) {
			co_await credentials->set_system_trust();
		} else {
			co_await credentials->set_x509_trust_file(
				_ca, seastar::tls::x509_crt_format::PEM);
		}
		if (!_cert.empty()) {
			co_await credentials->set_x509_key_file(
				_cert, _key, seastar::tls::x509_crt_format::PEM);
		}
		auto name = _server_name.empty() ? _host : _server_name;
		auto socket = co_await seastar::tls::connect(
			credentials, _address, std::move(name));
		co_return seastar::make_lw_shared<SinkConnection>(std::move(socket));
	}

private:
	seastar::sstring _host, _ca, _cert, _key, _server_name;
	seastar::socket_address _address;
};

} // namespace RapidIngestor
