// Seastar-based Fluent Forward protocol traffic generator.
//
// Opens N concurrent TCP (or Unix domain) connections per core and streams
// MessagePack Forward-mode messages ([tag, [[time, record], ...]]) toward a
// target endpoint as fast as possible (or at a bounded rate), for load
// testing rapid_ingestor or any other Fluent Forward protocol consumer.
//
// Example:
//   ./bin/forward_traffic_gen --host 127.0.0.1 --port 24224 -c 4 \
//       --connections 8 --entries-per-batch 20 --fields 6 --field-size 24
//
// Record shape is either the generic "fieldN" strings above, or - via
// --template <file.json> - an explicit, named/typed field schema matching a
// specific ClickHouse sink config variant (single-column text/json,
// multi-column, multi-column with aliasing). See
// forward_traffic_gen/templates/*.json and forward_template_loader.hh.
#include <seastar/core/app-template.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/timer.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/map_reduce.hh>
#include <seastar/net/api.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/tls.hh>
#include <seastar/util/log.hh>
#include <chrono>
#include <string>
#include <vector>
#include "forward_msgpack_writer.hh"
#include "forward_template_loader.hh"

namespace bpo = boost::program_options;

namespace {

struct Stats {
    uint64_t messages = 0;
    uint64_t batches = 0;
    uint64_t bytes = 0;
    Stats& operator+=(const Stats& o) {
        messages += o.messages;
        batches += o.batches;
        bytes += o.bytes;
        return *this;
    }
};

seastar::socket_address make_target_address(const seastar::sstring& host, uint16_t port,
                                              const seastar::sstring& unix_path) {
    if (!unix_path.empty()) {
        return seastar::socket_address(seastar::unix_domain_addr{unix_path});
    }
    seastar::net::inet_address addr(host);
    return seastar::make_ipv4_address({addr, port});
}

std::vector<std::string> parse_status_values(const seastar::sstring& value) {
    std::vector<std::string> values;
    std::string input(value);
    size_t start = 0;
    while (start <= input.size()) {
        auto end = input.find(',', start);
        auto item = input.substr(start, end == std::string::npos
            ? std::string::npos : end - start);
        if (item.empty()) {
            throw std::invalid_argument("--status-values must contain non-empty values");
        }
        values.push_back(std::move(item));
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return values;
}

class Worker {
public:
    Stats getStats() const { return _stats; }

    seastar::future<> stop() {
        _stop_requested = true;
        return seastar::make_ready_future<>();
    }

    seastar::future<> run(seastar::socket_address target, seastar::sstring tag,
                           unsigned connections, unsigned entries_per_batch,
                           std::vector<ForwardTrafficGen::FieldSpec> fields,
                           uint64_t batches_limit, uint32_t rate_per_sec,
                           seastar::shared_ptr<seastar::tls::certificate_credentials> tls_credentials,
                           seastar::sstring tls_server_name) {
        std::vector<seastar::future<>> conns;
        conns.reserve(connections);
        for (unsigned i = 0; i < connections; ++i) {
            conns.push_back(run_connection(target, tag, entries_per_batch, fields,
                                            batches_limit, rate_per_sec,
                                            tls_credentials, tls_server_name));
        }
        co_await seastar::when_all_succeed(std::move(conns));
    }

private:
    seastar::future<> run_connection(seastar::socket_address target, seastar::sstring tag,
                                      unsigned entries_per_batch,
                                      const std::vector<ForwardTrafficGen::FieldSpec>& fields,
                                      uint64_t batches_limit, uint32_t rate_per_sec,
                                      seastar::shared_ptr<seastar::tls::certificate_credentials> tls_credentials,
                                      const seastar::sstring& tls_server_name) {
        auto tmpl = ForwardTrafficGen::build_forward_template(tag, entries_per_batch, fields);
        try {
            seastar::connected_socket fd;
            if (tls_credentials) {
                fd = co_await seastar::tls::connect(
                    tls_credentials, target, tls_server_name);
            } else {
                fd = co_await seastar::connect(target);
            }
            auto out = fd.output();
            uint64_t sent = 0;
            auto next_tick = std::chrono::steady_clock::now();
            auto interval = rate_per_sec > 0
                ? std::chrono::microseconds(1000000 / rate_per_sec)
                : std::chrono::microseconds(0);
            while (!_stop_requested && (batches_limit == 0 || sent < batches_limit)) {
                tmpl.refresh_time();
                co_await out.write(tmpl.bytes.data(), tmpl.bytes.size());
                co_await out.flush();
                _stats.messages += tmpl.entries;
                _stats.batches += 1;
                _stats.bytes += tmpl.bytes.size();
                sent++;
                if (rate_per_sec > 0) {
                    next_tick += interval;
                    auto now = std::chrono::steady_clock::now();
                    if (next_tick > now) co_await seastar::sleep(next_tick - now);
                }
            }
            co_await out.close();
        } catch (const std::exception& e) {
            fmt::print("[shard {}] connection error: {}\n", seastar::this_shard_id(), e.what());
        }
    }

    Stats _stats;
    bool _stop_requested = false;
};

} // namespace

int main(int argc, char** argv) {
    seastar::app_template app;
    app.add_options()
        ("host", bpo::value<seastar::sstring>()->default_value("127.0.0.1"), "target host (TCP)")
        ("port", bpo::value<uint16_t>()->default_value(24224), "target port (TCP)")
        ("unix-path", bpo::value<seastar::sstring>()->default_value({}),
            "target unix domain socket path (overrides host/port)")
        ("tag", bpo::value<seastar::sstring>()->default_value("bench.tag"), "Forward protocol tag")
        ("connections", bpo::value<unsigned>()->default_value(1), "concurrent connections per core")
        ("entries-per-batch", bpo::value<unsigned>()->default_value(10), "log entries per Forward message")
        ("fields", bpo::value<unsigned>()->default_value(5), "string fields per record (ignored if --template is set)")
        ("field-size", bpo::value<unsigned>()->default_value(16), "bytes per field value, clamped to 31 (ignored if --template is set)")
        ("status-values", bpo::value<seastar::sstring>()->default_value({}),
            "optional comma-separated status values, e.g. error,ok; adds a named status field")
        ("template", bpo::value<seastar::sstring>()->default_value({}),
            "JSON file describing named/typed fields to generate (overrides --fields/--field-size); "
            "see forward_traffic_gen/templates/*.json for per-ClickHouse-schema-variant examples")
        ("batches", bpo::value<uint64_t>()->default_value(0), "batches per connection, 0 = unlimited")
        ("duration", bpo::value<uint32_t>()->default_value(0), "seconds to run, 0 = unlimited")
        ("rate", bpo::value<uint32_t>()->default_value(0), "max batches/sec per connection, 0 = unlimited")
        ("tls-ca", bpo::value<seastar::sstring>()->default_value({}),
            "PEM CA file for TLS server verification")
        ("trusted", bpo::value<seastar::sstring>()->default_value({}),
            "alias for --tls-ca")
        ("tls-cert", bpo::value<seastar::sstring>()->default_value({}),
            "PEM client certificate for mutual TLS")
        ("certificate", bpo::value<seastar::sstring>()->default_value({}),
            "alias for --tls-cert")
        ("tls-key", bpo::value<seastar::sstring>()->default_value({}),
            "PEM client private key for mutual TLS")
        ("key", bpo::value<seastar::sstring>()->default_value({}),
            "alias for --tls-key")
        ("tls-server-name", bpo::value<seastar::sstring>()->default_value("localhost"),
            "TLS server name used for certificate verification");

    return app.run(argc, argv, [&app]() -> seastar::future<> {
        auto& cfg = app.configuration();
        auto host = cfg["host"].as<seastar::sstring>();
        auto port = cfg["port"].as<uint16_t>();
        auto unix_path = cfg["unix-path"].as<seastar::sstring>();
        auto tag = cfg["tag"].as<seastar::sstring>();
        auto connections = cfg["connections"].as<unsigned>();
        auto entries_per_batch = cfg["entries-per-batch"].as<unsigned>();
        auto fields = cfg["fields"].as<unsigned>();
        auto field_size = std::min(cfg["field-size"].as<unsigned>(), 31u);
        auto template_path = cfg["template"].as<seastar::sstring>();
        auto batches = cfg["batches"].as<uint64_t>();
        auto duration = cfg["duration"].as<uint32_t>();
        auto rate = cfg["rate"].as<uint32_t>();
        auto tls_ca = cfg["tls-ca"].as<seastar::sstring>();
        auto tls_cert = cfg["tls-cert"].as<seastar::sstring>();
        auto tls_key = cfg["tls-key"].as<seastar::sstring>();
        if (tls_ca.empty()) tls_ca = cfg["trusted"].as<seastar::sstring>();
        if (tls_cert.empty()) tls_cert = cfg["certificate"].as<seastar::sstring>();
        if (tls_key.empty()) tls_key = cfg["key"].as<seastar::sstring>();
        auto tls_server_name = cfg["tls-server-name"].as<seastar::sstring>();
        seastar::shared_ptr<seastar::tls::certificate_credentials> tls_credentials;
        if (!tls_ca.empty() || !tls_cert.empty() || !tls_key.empty()) {
            if (tls_ca.empty()) {
                throw std::invalid_argument("--tls-ca is required when TLS is enabled");
            }
            if (tls_cert.empty() != tls_key.empty()) {
                throw std::invalid_argument(
                    "--tls-cert and --tls-key must be provided together");
            }
            tls_credentials = seastar::make_shared<
                seastar::tls::certificate_credentials>();
            co_await tls_credentials->set_x509_trust_file(
                tls_ca, seastar::tls::x509_crt_format::PEM);
            if (!tls_cert.empty()) {
                co_await tls_credentials->set_x509_key_file(
                    tls_cert, tls_key, seastar::tls::x509_crt_format::PEM);
            }
        }

        std::vector<ForwardTrafficGen::FieldSpec> field_specs;
        if (!template_path.empty()) {
            auto loaded = ForwardTrafficGen::load_template(std::string(template_path));
            field_specs = std::move(loaded.fields);
            if (!loaded.tag.empty() && cfg["tag"].defaulted()) {
                tag = seastar::sstring(loaded.tag);
            }
            fmt::print("loaded template '{}': {} field(s), tag='{}'\n",
                std::string(template_path), field_specs.size(), tag);
        } else {
            field_specs = ForwardTrafficGen::make_generic_fields(fields, field_size);
            auto status_values = cfg["status-values"].as<seastar::sstring>();
            if (!status_values.empty()) {
                ForwardTrafficGen::FieldSpec status;
                status.name = "status";
                status.type = ForwardTrafficGen::FieldSpec::Type::String;
                status.values = parse_status_values(status_values);
                field_specs.push_back(std::move(status));
            }
        }

        auto target = make_target_address(host, port, unix_path);

        auto workers = seastar::make_lw_shared<seastar::sharded<Worker>>();
        co_await workers->start();

        auto last = seastar::make_lw_shared<Stats>();
        seastar::timer<> stats_timer;
        stats_timer.set_callback([workers, last] {
            (void)workers->map_reduce(seastar::adder<Stats>(), &Worker::getStats).then([last](Stats s) {
                fmt::print("total: messages={} batches={} bytes={}  (delta: msgs/s={} bytes/s={})\n",
                    s.messages, s.batches, s.bytes, s.messages - last->messages, s.bytes - last->bytes);
                *last = s;
            });
        });
        stats_timer.arm_periodic(std::chrono::seconds(1));

        auto run_fut = workers->invoke_on_all(&Worker::run, target, tag, connections,
                                               entries_per_batch, field_specs, batches, rate,
                                               tls_credentials, tls_server_name);

        if (duration > 0) {
            co_await seastar::sleep(std::chrono::seconds(duration));
            co_await workers->invoke_on_all(&Worker::stop);
        }
        co_await std::move(run_fut);
        stats_timer.cancel();
        auto final_stats = co_await workers->map_reduce(
            seastar::adder<Stats>(), &Worker::getStats);
        fmt::print("final: messages={} batches={} bytes={}\n",
            final_stats.messages, final_stats.batches, final_stats.bytes);
        co_await workers->stop();
    });
}
