
#include<chrono>
#include <seastar/core/app-template.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/when_all.hh>
#include <seastar/http/httpd.hh>
#include <cstdio>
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
seastar::sharded<seastar::httpd::http_server_control> gPrometheusServers;
seastar::sharded<RapidIngestor::ComponentMetricsRegistry> gComponentMetrics;

seastar::future<RapidIngestor::RapidIngestorStats> get_all_stats(seastar::sharded<RapidIngestor::Listener>* listener){
	return listener->map_reduce(seastar::adder<RapidIngestor::RapidIngestorStats>(),&RapidIngestor::Listener::getStats);
}

int main(int argc, char **argv){
	if (argc >= 2 && std::string_view(argv[1]) == "validate-config") {
		if (argc != 3) {
			std::fprintf(stderr,
				"usage: %s validate-config <config.json>\n", argv[0]);
			return 2;
		}
		char program[] = "rapid_ingestor";
		char* validate_argv[] = {program, nullptr};
		seastar::app_template validate_app;
		const seastar::sstring path = argv[2];
		return validate_app.run_deprecated(1, validate_argv, [path] {
			auto config = seastar::make_lw_shared<RapidIngestor::Config>(path);
			return config->read().then([path] {
				fmt::print("configuration valid: {} (schema_version=1)\n", path);
				seastar::engine().exit(0);
			}).handle_exception([path](std::exception_ptr error) {
				try {
					std::rethrow_exception(error);
				} catch (const std::exception& e) {
					fmt::print(stderr, "configuration invalid: {}\n", e.what());
				} catch (...) {
					fmt::print(stderr, "configuration invalid: non-standard exception\n");
				}
				seastar::engine().exit(2);
			});
		});
	}
	// Startup diagnostics must remain visible when stdout is redirected by a
	// supervisor or the system-test harness.
	std::setvbuf(stdout, nullptr, _IONBF, 0);
	std::setvbuf(stderr, nullptr, _IONBF, 0);
	seastar::app_template app;
        app.add_options()
                        ("config", bpo::value<seastar::sstring>()->default_value({}), "path to config file");
        return app.run_deprecated(argc, argv, [&app]{
                auto& args = app.configuration();
			seastar::lw_shared_ptr<RapidIngestor::Config> config = seastar::make_lw_shared<RapidIngestor::Config>(args["config"].as<seastar::sstring>());
		seastar::engine().at_exit([] {
			fmt::print("at_exist\n");
			return seastar::parallel_for_each(listeners,
				[](auto* listener) {
					return listener->stop();
				}).then([] {
					return gComponentMetrics.stop();
				}).then([] {
					return gPrometheusServers.stop();
				});
                });
		fmt::print("main\n");
		return gPrometheusServers.start().then([] {
			return gComponentMetrics.start();
		}).then([config] {
			return config->read();
		}).then([config] {
			const auto* metrics_source = config->getInternalMetricsSource();
			return gComponentMetrics.invoke_on_all(
				[metrics_source](RapidIngestor::ComponentMetricsRegistry& metrics) {
					metrics.configure(metrics_source);
				});
		}).then([config]{
				auto exporter = config->getPrometheusExporterSink();
				seastar::future<> exporter_start =
					seastar::make_ready_future<>();
				if (exporter) {
					seastar::prometheus::config prometheus_config;
					prometheus_config.prefix = "rapid_ingestor";
					exporter_start = gPrometheusServers.invoke_on(0,
						[exporter, prometheus_config](
							seastar::httpd::http_server_control& server) {
						return server.start("rapid_ingestor_prometheus").then(
							[exporter, prometheus_config, &server] {
						return seastar::prometheus::add_prometheus_routes(
							server.server(),
							prometheus_config);
					}).then([exporter, &server] {
						if (exporter->path != "/metrics") {
							fmt::print(stderr,
								"prometheus_exporter path '{}' is parsed but Seastar's "
								"built-in metrics handler is exposed at /metrics\n",
								exporter->path);
						}
						return server.listen(seastar::socket_address(
							seastar::ipv4_addr(
								std::string(exporter->address), exporter->port)));
					});
					});
				}
				return exporter_start.then([config] {
				const auto& sources = config->getSources();
				auto src = sources.begin();
				size_t source_index = 0;
				std::vector<seastar::future<>> futs;
				for (;src != sources.end();src++){
					const seastar::sstring source_id = src->id.empty()
						? seastar::sstring(fmt::format("source_{}", source_index)) : src->id;
					++source_index;
					fmt::print(stderr,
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
							fmt::print("Listener {}:{} ({}) Messages parsed {} bytes processed {} "
								"rows inserted {} buffered rows {} pending bytes {} fatal errors {}\n",
								source.ipaddr, source.port, source.protocol, stats.messagesParsed,
								stats.bytesProcessed, stats.rowsInserted, stats.bufferedRows,
								stats.unparsedBufferSize, stats.fatalErrors);
						});
					});
					statsTimers[statsTimers.size()-1].arm_periodic(std::chrono::seconds(1));
					auto fut = listener->start().then([source=*src, source_id, config, listener] {
						const auto& sinks = config->getSinks();
						std::vector<RapidIngestor::Sink> sink_configs(sinks.begin(), sinks.end());
						auto pipeline = config->getPipeline();
						return listener->invoke_on_all(
							[sink_configs = std::move(sink_configs),
							 pipeline = std::move(pipeline), source, source_id,
							 config,
							 metrics_source = config->getInternalMetricsSource(),
							 component_metrics = &gComponentMetrics]
							(RapidIngestor::Listener& local_listener) mutable {
							return local_listener.listen(
								source.ipaddr, source.port, sink_configs, pipeline,
								source_id, source.protocol, source.key,
								source.cert, source.trusted,
								source.max_input_bytes, source.max_connections,
								source.rate_limit_bytes_per_second,
								source.rate_limit_burst_bytes,
								metrics_source, &component_metrics->local());
							}).handle_exception(
							[source](std::exception_ptr ep) {
							try {
								std::rethrow_exception(ep);
							} catch (const std::exception& e) {
								fmt::print(stderr,
									"listener startup failed for {}:{} protocol={} "
									"certificate={} key={} trusted={}: {}\n",
									source.ipaddr, source.port, source.protocol,
									source.cert.empty() ? "<none>" : source.cert,
									source.key.empty() ? "<none>" : source.key,
									source.trusted.empty() ? "<none>" : source.trusted,
									e.what());
							} catch (...) {
								fmt::print(stderr,
									"listener startup failed for {}:{} protocol={} "
									"with a non-standard exception\n",
									source.ipaddr, source.port, source.protocol);
							}
							seastar::engine().exit(1);
							return seastar::make_ready_future<>();
						});
					});
					futs.push_back(std::move(fut));
				}
				return seastar::when_all(futs.begin(), futs.end()).then([] (auto futs){
					return seastar::make_ready_future<>();
				});
				});
			});
		});
}
