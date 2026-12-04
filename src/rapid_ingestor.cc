
#include<chrono>
#include <seastar/core/app-template.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/when_all.hh>
#include "rapid_ingestor_config.hh"
#include "rapid_ingestor_tcp_af_helper.hh"
#include "rapid_ingestor_unix_af_helper.hh"
#include "rapid_ingestor_listener.hh"

namespace bpo = boost::program_options;

//auto listeners = new seastar::sharded<RapidIngestor::Listener>();
std::vector<seastar::sharded<RapidIngestor::Listener>*> listeners;
//seastar::timer<> statsTimer = seastar::timer<>();
std::vector<seastar::timer<>> statsTimers;
RapidIngestor::RapidIngestorStats gMessagesProcessed;

seastar::future<RapidIngestor::RapidIngestorStats> get_all_stats(seastar::sharded<RapidIngestor::Listener>* listener){
	return listener->map_reduce(seastar::adder<RapidIngestor::RapidIngestorStats>(),&RapidIngestor::Listener::getStats);
}

int main(int argc, char **argv){
	seastar::app_template app;
        app.add_options()
                        ("config", bpo::value<seastar::sstring>()->default_value({}), "path to config file");
        return app.run_deprecated(argc, argv, [&app]{
                auto& args = app.configuration();
			seastar::lw_shared_ptr<RapidIngestor::Config> config = seastar::make_lw_shared<RapidIngestor::Config>(args["config"].as<seastar::sstring>());
		seastar::engine().at_exit([] {
			fmt::print("at_exist\n");
                        return seastar::make_ready_future<>();
                });
		fmt::print("main\n");
		return config->read().then([config]{
				const auto& sources = config->getSources();
				auto src = sources.begin();
				size_t source_index = 0;
				std::vector<seastar::future<>> futs;
				for (;src != sources.end();src++){
					const seastar::sstring source_id = src->id.empty()
						? seastar::sstring(fmt::format("source_{}", source_index)) : src->id;
					++source_index;
					fmt::print(
						"created listener {}:{} protocol={} tls={} certificate={} key={} trusted={}\n",
						src->ipaddr, src->port, src->protocol,
						!src->cert.empty() || !src->key.empty() || !src->trusted.empty(),
						src->cert.empty() ? "<none>" : src->cert,
						src->key.empty() ? "<none>" : src->key,
						src->trusted.empty() ? "<none>" : src->trusted);
					auto listener = new seastar::sharded<RapidIngestor::Listener>();
					listeners.push_back(listener);
					statsTimers.push_back(seastar::timer<>());
					statsTimers[statsTimers.size()-1].set_callback([listener, source=*src]{
						get_all_stats(listener).then([source](RapidIngestor::RapidIngestorStats stats){
							gMessagesProcessed += stats;
							fmt::print("Listener {}:{} ({}) Total messages {} bytes {} rows inserted {} unparsed {} fatal errors {}\n",
								source.ipaddr, source.port, source.protocol, stats.messagesParsed,
								stats.bytesProcessed, stats.rowsInserted, stats.unparsedBufferSize,stats.fatalErrors);
						});
					});
					statsTimers[statsTimers.size()-1].arm_periodic(std::chrono::seconds(1));
					auto fut = listener->start().then([source=*src, source_id, config, listener] {
						const auto& sinks = config->getSinks();
						std::vector<RapidIngestor::Sink> sink_configs(sinks.begin(), sinks.end());
						auto pipeline = config->getPipeline();
						return listener->invoke_on_all(
							[sink_configs = std::move(sink_configs),
							 pipeline = std::move(pipeline), source, source_id]
							(RapidIngestor::Listener& local_listener) mutable {
							return local_listener.listen(
								source.ipaddr, source.port, sink_configs, pipeline,
								source_id, source.protocol, source.key,
								source.cert, source.trusted,
								source.max_input_bytes, source.max_connections,
								source.rate_limit_bytes_per_second,
								source.rate_limit_burst_bytes);
							}).handle_exception(
							[source](std::exception_ptr ep) {
							fmt::print(stderr,
								"listener startup failed for {}:{} protocol={} "
								"certificate={} key={} trusted={}\n",
								source.ipaddr, source.port, source.protocol,
								source.cert.empty() ? "<none>" : source.cert,
								source.key.empty() ? "<none>" : source.key,
								source.trusted.empty() ? "<none>" : source.trusted);
							return seastar::make_exception_future<>(ep);
						});
					});
					futs.push_back(std::move(fut));
				}
				return seastar::when_all(futs.begin(), futs.end()).then([] (auto futs){
					return seastar::make_ready_future<>();
				});
			});
		});
}
