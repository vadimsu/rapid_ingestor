#pragma once

#include <vector>
#include <memory>
#include <unordered_map>
#include <optional>
#include <seastar/core/seastar.hh>
#include "seastar/net/api.hh"
#include <seastar/net/inet_address.hh>
#include "rapid_ingestor_af_helper.hh"
#include "rapid_ingestor_config.hh"
#include "rapid_ingestor_pipeline.hh"
#include "rapid_ingestor_stats.hh"

namespace RapidIngestor{

	class IProtocol;
	class InputAdmission;
	typedef enum {
		FORWARD_PROTOCOL
	}ProtocolType;

	class Listener : public seastar::enable_lw_shared_from_this<Listener> {
		public:
			Listener(): _protocol_type(FORWARD_PROTOCOL){
			}
			~Listener(){fmt::print("{} {}\n",__func__,__LINE__);}
			seastar::future<> stop();
			// `sink` is optional (database_type empty = no sink configured); when
			// present, a per-shard ClickHouseSink is started before accepting any
			// connections and wired into every accepted Protocol.
			seastar::future<> listen(seastar::sstring ip, uint16_t port,
				std::vector<Sink> sinks, PipelineGraph graph,
				seastar::sstring source_id, seastar::sstring protocol_type,
				seastar::sstring key, seastar::sstring cert,
				seastar::sstring trusted, size_t max_input_bytes = 0,
				size_t max_connections = 1024,
				size_t rate_limit_bytes_per_second = 0,
				size_t rate_limit_burst_bytes = 0,
				const InternalMetricsSource* metrics_source = nullptr,
				ComponentMetricsRegistry* component_metrics = nullptr);
			seastar::future<> onProtocolDone(seastar::shared_ptr<IProtocol> protocol);
			RapidIngestorStats getStats();
		private:
			seastar::shared_ptr<AfHelper> _afHelper;
			std::unordered_map<seastar::socket_address, seastar::shared_ptr<IProtocol>> _protocols;
			RapidIngestorStats _stats;
			seastar::shared_ptr<InputAdmission> _admission;
			seastar::lw_shared_ptr<PipelineRouter> _router;
			ProtocolType _protocol_type;
	};
}
