#pragma once

#include "seastar/net/api.hh"
#include <seastar/net/inet_address.hh>
#include <seastar/net/tls.hh>

#include "rapid_ingestor_af_helper.hh"

namespace RapidIngestor {

class TlsAfHelper : public AfHelper {
public:
	TlsAfHelper(const seastar::sstring& ip, uint16_t port,
		seastar::shared_ptr<seastar::tls::server_credentials> credentials)
		: _credentials(std::move(credentials)) {
		seastar::net::inet_address in(seastar::sstring(ip.data(), ip.size()));
		_address = seastar::make_ipv4_address({in, port});
		seastar::listen_options options;
		options.reuse_address = true;
		_listener = seastar::listen(getAddress(), options);
	}

	seastar::future<seastar::connected_socket> connect() override {
		throw std::logic_error("connect is not implemented");
	}

	seastar::future<seastar::accept_result> accept() override {
		return _listener.accept().then([this](
			seastar::accept_result result) mutable {
			return seastar::tls::wrap_server(
				_credentials, std::move(result.connection)).then(
				[this, result = std::move(result)](
					seastar::connected_socket socket) mutable {
					result.connection = std::move(socket);
					return seastar::make_ready_future<seastar::accept_result>(
						std::move(result));
				}).handle_exception([this](std::exception_ptr) {
					fmt::print(stderr,
						"TLS handshake failed; closing connection\n");
					return accept();
				});
		});
	}

	seastar::socket_address getAddress() override {
		return _address;
	}

private:
	seastar::socket_address _address;
	seastar::server_socket _listener;
	seastar::shared_ptr<seastar::tls::server_credentials> _credentials;
};

} // namespace RapidIngestor
