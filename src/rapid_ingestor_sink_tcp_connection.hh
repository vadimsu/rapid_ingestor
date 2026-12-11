#pragma once

#include "rapid_ingestor_sink_connection.hh"
#include <seastar/net/inet_address.hh>

namespace RapidIngestor {

class SinkTcpConnection : public SinkConnectionTransport {
public:
	SinkTcpConnection(seastar::sstring host, uint16_t port)
		: _address(seastar::socket_address(seastar::ipv4_addr(
			std::string(host.data(), host.size()), port))) {}

	seastar::future<seastar::lw_shared_ptr<SinkConnection>> connect() override {
		return seastar::connect(_address).then([](seastar::connected_socket socket) {
			socket.set_nodelay(true);
			return seastar::make_lw_shared<SinkConnection>(std::move(socket));
		});
	}

private:
	seastar::socket_address _address;
};

} // namespace RapidIngestor
