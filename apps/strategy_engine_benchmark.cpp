#include "oms/gateway.h"
#include "oms/journal.h"
#include "strat/market_feed.h"
#include "strat/runtime.h"
#include "strat/strategy.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <unistd.h>

namespace {

constexpr const char* kSchema = "strategy_engine_benchmark/v1";
constexpr const char* kInstrument = "IF.BENCH";

struct Options {
  std::size_t events{1'000'000};
  std::optional<std::size_t> orders;
  std::size_t rounds{5};
  std::string output;
};

std::size_t parse_size(const std::string& text, const std::string& name) {
  if (text.empty() || text.front() == '-') {
    throw std::runtime_error("invalid non-negative integer for " + name + ": " + text);
  }
  std::size_t consumed = 0;
  const unsigned long long value = std::stoull(text, &consumed, 0);
  if (consumed != text.size()) {
    throw std::runtime_error("invalid non-negative integer for " + name + ": " + text);
  }
  if (value > std::numeric_limits<std::size_t>::max()) {
    throw std::runtime_error(name + " exceeds the platform size range");
  }
  return static_cast<std::size_t>(value);
}

Options parse_options(int argc, char** argv) {
  Options options;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    const auto next = [&]() -> std::string {
      if (index + 1 >= argc) {
        throw std::runtime_error("missing value for " + argument);
      }
      return argv[++index];
    };
    if (argument == "--events") {
      options.events = parse_size(next(), "events");
    } else if (argument == "--orders") {
      options.orders = parse_size(next(), "orders");
    } else if (argument == "--rounds") {
      options.rounds = parse_size(next(), "rounds");
    } else if (argument == "--output") {
      options.output = next();
    } else {
      throw std::runtime_error("unknown option: " + argument);
    }
  }
  if (options.rounds == 0) {
    throw std::runtime_error("rounds must be positive");
  }
  if (!options.orders.has_value()) {
    options.orders = options.events;
  }
  const auto maximum_time = static_cast<std::size_t>(
      std::numeric_limits<std::int64_t>::max() / 1'000'000);
  if (options.events > maximum_time) {
    throw std::runtime_error("events exceeds the synthetic timestamp range");
  }
  return options;
}

std::vector<md::MarketEvent> make_events(std::size_t count) {
  std::vector<md::MarketEvent> events;
  events.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    md::MarketEvent event{};
    event.protocol = md::Protocol::Custom;
    event.kind = md::EventKind::Quote;
    event.continuity = md::Continuity::Strict;
    event.session_state = md::SessionState::Streaming;
    event.source_id = 0;
    event.instrument_id = 1;
    event.price_scale = 1;
    event.quantity_scale = 1;
    event.local_sequence = static_cast<std::uint64_t>(index) + 1;
    event.exchange_time_ns = static_cast<std::int64_t>(index + 1) * 1'000'000;
    event.receive_time_ns = event.exchange_time_ns + 1'000;
    event.last_price = 1'000;
    event.depth = 1;
    event.bid_prices[0] = 999;
    event.ask_prices[0] = 1'001;
    event.bid_quantities[0] = 10;
    event.ask_quantities[0] = 10;
    event.upper_limit_price = 2'000;
    event.lower_limit_price = 1;
    events.push_back(event);
  }
  return events;
}

class BenchmarkStrategy final : public strat::Strategy {
 public:
  BenchmarkStrategy(oms::SimulatedGateway& gateway, std::size_t order_limit)
      : gateway_(gateway), order_limit_(order_limit) {}

  void on_market(const strat::MarketView& view, strat::StrategyContext& context) override {
    if (attempts_ == order_limit_ || !view.two_sided()) {
      return;
    }
    ++attempts_;
    oms::NewOrderCommand command;
    command.side = oms::Side::Buy;
    command.offset = oms::Offset::Open;
    command.price = view.bid();
    command.quantity = 1;
    last_order_id_.clear();
    strat::SubmitOutcome outcome = context.submit(command);
    if (outcome.ok() && !outcome.result.duplicate) {
      last_order_id_ = std::move(outcome.order_id);
      last_price_ = command.price;
    }
  }

  void on_report(const oms::ExecutionReport& report, strat::StrategyContext& context) override {
    if (report.type != oms::ReportType::Accepted || report.order_id != last_order_id_ ||
        last_order_id_.empty()) {
      return;
    }
    oms::ExecutionReport trade;
    trade.report_id = report.report_id + "-trade";
    trade.order_id = report.order_id;
    trade.type = oms::ReportType::Trade;
    trade.cumulative_quantity = 1;
    trade.leaves_quantity = 0;
    trade.last_quantity = 1;
    trade.last_price = last_price_;
    trade.timestamp_ns = context.now_ns();
    trade.trade_id = trade.report_id;
    gateway_.emit(trade);
    last_order_id_.clear();
  }

 private:
  oms::SimulatedGateway& gateway_;
  std::size_t order_limit_;
  std::size_t attempts_{0};
  std::string last_order_id_;
  oms::Price last_price_{0};
};

struct RoundResult {
  std::size_t round{0};
  std::uint64_t elapsed_ns{0};
  std::uint64_t external_orders{0};
  strat::RunStats stats;
  std::string exception;
};

std::size_t latency_capacity(const Options& options) {
  const std::size_t orders = *options.orders;
  if (orders > (std::numeric_limits<std::size_t>::max() - 2) / 2) {
    throw std::runtime_error("orders exceeds the latency capacity range");
  }
  return std::max({options.events, orders * 2 + 2, std::size_t{1}});
}

RoundResult run_round(const Options& options, std::size_t round, std::size_t capacity) {
  RoundResult result;
  result.round = round;

  oms::Instrument instrument;
  instrument.id = kInstrument;
  instrument.tick_size = 1;
  instrument.lot_size = 1;
  instrument.reference_price = 1'000;
  instrument.lower_limit = 1;
  instrument.upper_limit = 2'000;
  instrument.require_market = true;
  instrument.market_max_age_ns = 0;

  oms::RiskConfig risk;
  risk.max_order_quantity = 1;
  risk.max_order_notional = std::numeric_limits<oms::Money>::max() / 4;
  risk.allow_short = true;
  risk.require_market = true;
  risk.allow_replay_market = true;
  risk.market_max_age_ns = 0;

  strat::RuntimeConfig config;
  config.instrument_id = kInstrument;
  config.strategy_id = "benchmark";
  config.run_id = "benchmark-" + std::to_string(round);
  config.instrument = instrument;
  config.risk = risk;
  config.account.cash = std::numeric_limits<oms::Money>::max() / 4;
  config.idle_sleep_ns = 0;
  config.collect_latency = true;
  config.latency_capacity = capacity;
  config.order_capacity = *options.orders;
  config.retain_reports = false;

  oms::SimulatedGateway gateway(20261210ULL + static_cast<unsigned long long>(round));
  if (!gateway.connect()) {
    throw std::runtime_error("simulated gateway connect failed");
  }
  auto strategy = std::make_unique<BenchmarkStrategy>(gateway, *options.orders);
  auto feed = std::make_unique<strat::SyntheticFeed>(make_events(options.events));
  strat::Runtime runtime(std::move(config), std::move(feed), gateway, std::move(strategy));

  const auto started = std::chrono::steady_clock::now();
  result.stats = runtime.run();
  const auto ended = std::chrono::steady_clock::now();
  result.elapsed_ns = static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(ended - started).count());
  result.external_orders = static_cast<std::uint64_t>(gateway.external_new_count());
  return result;
}

struct MetricSpec {
  const char* name;
  strat::LatencyStats strat::RunStats::* field;
};

constexpr std::array<MetricSpec, 5> kMetrics{{
    {"tick_to_order", &strat::RunStats::tick_to_order},
    {"on_market", &strat::RunStats::on_market},
    {"on_report", &strat::RunStats::on_report},
    {"order_to_report", &strat::RunStats::order_to_report},
    {"order_to_trade", &strat::RunStats::order_to_trade},
}};

std::string json_escape(std::string_view value) {
  std::string escaped;
  escaped.reserve(value.size());
  constexpr char hex[] = "0123456789abcdef";
  for (const char raw : value) {
    const auto character = static_cast<unsigned char>(raw);
    switch (character) {
      case '"':
        escaped += "\\\"";
        break;
      case '\\':
        escaped += "\\\\";
        break;
      case '\b':
        escaped += "\\b";
        break;
      case '\f':
        escaped += "\\f";
        break;
      case '\n':
        escaped += "\\n";
        break;
      case '\r':
        escaped += "\\r";
        break;
      case '\t':
        escaped += "\\t";
        break;
      default:
        if (character < 0x20) {
          escaped += "\\u00";
          escaped.push_back(hex[character >> 4]);
          escaped.push_back(hex[character & 0x0f]);
        } else {
          escaped.push_back(static_cast<char>(character));
        }
    }
  }
  return escaped;
}

void write_latency(std::ostream& output, const strat::LatencyStats& stats) {
  output << "{\"count\":" << stats.count << ",\"dropped\":" << stats.dropped
         << ",\"p50\":" << stats.p50 << ",\"p99\":" << stats.p99
         << ",\"p999\":" << stats.p999 << ",\"max\":" << stats.max
         << ",\"total_ns\":" << stats.total_ns << '}';
}

void write_latency_summary(std::ostream& output, const strat::LatencyStats& stats) {
  const double mean = stats.count == 0
                          ? 0.0
                          : static_cast<double>(stats.total_ns) / static_cast<double>(stats.count);
  output << "{\"count\":" << stats.count << ",\"dropped\":" << stats.dropped
         << ",\"total_ns\":" << stats.total_ns << ",\"max\":" << stats.max
         << ",\"mean_ns\":" << mean << '}';
}

double throughput(std::uint64_t count, std::uint64_t elapsed_ns) {
  return elapsed_ns == 0 ? 0.0
                         : static_cast<double>(count) * 1'000'000'000.0 /
                               static_cast<double>(elapsed_ns);
}

std::uint64_t dropped_samples(const strat::RunStats& stats) {
  std::uint64_t dropped = 0;
  for (const auto& metric : kMetrics) {
    dropped += (stats.*metric.field).dropped;
  }
  return dropped;
}

bool failed(const RoundResult& result, const Options& options) {
  const strat::RunStats& stats = result.stats;
  return !result.exception.empty() || !stats.error.empty() || stats.events != options.events ||
         result.external_orders != *options.orders || dropped_samples(stats) != 0 ||
         stats.feed_errors != 0 || stats.strategy_errors != 0 || stats.queue_errors != 0 ||
         stats.risk_rejections != 0 || stats.gateway_failures != 0 ||
         stats.duplicate_commands != 0 || stats.market_rejections != 0 ||
         stats.rejected_reports != 0;
}

void write_errors(std::ostream& output, const strat::RunStats& stats) {
  output << "{\"feed\":" << stats.feed_errors << ",\"strategy\":" << stats.strategy_errors
         << ",\"queue\":" << stats.queue_errors << ",\"risk_rejections\":"
         << stats.risk_rejections << ",\"gateway_failures\":" << stats.gateway_failures
         << ",\"duplicate_commands\":" << stats.duplicate_commands
         << ",\"market_rejections\":" << stats.market_rejections
         << ",\"rejected_reports\":" << stats.rejected_reports << ",\"message\":\""
         << json_escape(stats.error) << "\"}";
}

void write_environment(std::ostream& output) {
  const long online_cpus = ::sysconf(_SC_NPROCESSORS_ONLN);
#if defined(__OPTIMIZE__)
  constexpr bool optimized = true;
#else
  constexpr bool optimized = false;
#endif
#if defined(__OPTIMIZE_SIZE__)
  constexpr bool optimize_size = true;
#else
  constexpr bool optimize_size = false;
#endif
#if defined(__NO_INLINE__)
  constexpr bool no_inline = true;
#else
  constexpr bool no_inline = false;
#endif
#if defined(NDEBUG)
  constexpr bool ndebug = true;
#else
  constexpr bool ndebug = false;
#endif
#if defined(__VERSION__)
  const std::string compiler = __VERSION__;
#else
  const std::string compiler = "unknown";
#endif
  output << "{\"cpp_standard\":" << __cplusplus << ",\"compiler\":\""
         << json_escape(compiler) << "\",\"online_cpus\":" << online_cpus
         << ",\"optimization\":{\"optimized\":" << std::boolalpha << optimized
         << ",\"optimize_size\":" << optimize_size << ",\"no_inline\":" << no_inline
         << ",\"ndebug\":" << ndebug << "}}";
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const Options options = parse_options(argc, argv);
    const std::size_t capacity = latency_capacity(options);
    std::vector<RoundResult> results;
    results.reserve(options.rounds);
    for (std::size_t index = 0; index < options.rounds; ++index) {
      RoundResult result;
      result.round = index + 1;
      try {
        result = run_round(options, index + 1, capacity);
      } catch (const std::exception& error) {
        result.exception = error.what();
      } catch (...) {
        result.exception = "unknown exception";
      }
      results.push_back(std::move(result));
    }

    std::uint64_t total_elapsed_ns = 0;
    std::uint64_t total_events = 0;
    std::uint64_t total_orders = 0;
    std::uint64_t total_dropped = 0;
    std::uint64_t failed_rounds = 0;
    strat::RunStats totals;
    std::array<strat::LatencyStats, 5> latency_totals;
    for (const auto& result : results) {
      total_elapsed_ns += result.elapsed_ns;
      total_events += result.stats.events;
      total_orders += result.external_orders;
      total_dropped += dropped_samples(result.stats);
      failed_rounds += failed(result, options) ? std::uint64_t{1} : std::uint64_t{0};
      totals.feed_errors += result.stats.feed_errors;
      totals.strategy_errors += result.stats.strategy_errors;
      totals.queue_errors += result.stats.queue_errors;
      totals.risk_rejections += result.stats.risk_rejections;
      totals.gateway_failures += result.stats.gateway_failures;
      totals.duplicate_commands += result.stats.duplicate_commands;
      totals.market_rejections += result.stats.market_rejections;
      totals.rejected_reports += result.stats.rejected_reports;
      for (std::size_t index = 0; index < kMetrics.size(); ++index) {
        const strat::LatencyStats& source = result.stats.*kMetrics[index].field;
        strat::LatencyStats& total = latency_totals[index];
        total.count += source.count;
        total.dropped += source.dropped;
        total.total_ns += source.total_ns;
        total.max = std::max(total.max, source.max);
      }
    }

    std::ostringstream json;
    json << std::setprecision(17);
    json << "{\"schema\":\"" << kSchema << "\",\"environment\":";
    write_environment(json);
    json << ",\"config\":{\"events\":" << options.events << ",\"orders\":" << *options.orders
         << ",\"rounds\":" << options.rounds << ",\"latency_capacity\":" << capacity
         << "},\"rounds\":[";
    for (std::size_t index = 0; index < results.size(); ++index) {
      const RoundResult& result = results[index];
      if (index != 0) {
        json << ',';
      }
      json << "{\"round\":" << result.round << ",\"elapsed_ns\":" << result.elapsed_ns
           << ",\"events\":" << result.stats.events << ",\"orders\":" << result.external_orders
           << ",\"submissions\":" << result.stats.submissions
           << ",\"orders_sent\":" << result.stats.orders_sent
           << ",\"reports\":" << result.stats.reports
           << ",\"trade_reports\":" << result.stats.trade_reports
           << ",\"event_throughput_per_s\":"
           << throughput(result.stats.events, result.elapsed_ns)
           << ",\"order_throughput_per_s\":"
           << throughput(result.external_orders, result.elapsed_ns)
           << ",\"dropped_samples\":" << dropped_samples(result.stats) << ",\"latency\":{";
      for (std::size_t metric = 0; metric < kMetrics.size(); ++metric) {
        if (metric != 0) {
          json << ',';
        }
        json << '"' << kMetrics[metric].name << "\":";
        write_latency(json, result.stats.*kMetrics[metric].field);
      }
      json << "},\"errors\":";
      write_errors(json, result.stats);
      json << ",\"exception\":\"" << json_escape(result.exception) << "\"}";
    }
    json << "],\"summary\":{\"rounds\":" << results.size()
         << ",\"failed_rounds\":" << failed_rounds << ",\"elapsed_ns\":" << total_elapsed_ns
         << ",\"events\":" << total_events << ",\"orders\":" << total_orders
         << ",\"event_throughput_per_s\":" << throughput(total_events, total_elapsed_ns)
         << ",\"order_throughput_per_s\":" << throughput(total_orders, total_elapsed_ns)
         << ",\"dropped_samples\":" << total_dropped << ",\"latency\":{";
    for (std::size_t metric = 0; metric < kMetrics.size(); ++metric) {
      if (metric != 0) {
        json << ',';
      }
      json << '"' << kMetrics[metric].name << "\":";
      write_latency_summary(json, latency_totals[metric]);
    }
    json << "},\"errors\":";
    write_errors(json, totals);
    json << ",\"messages\":[";
    bool first_message = true;
    for (const auto& result : results) {
      for (const std::string* message : {&result.stats.error, &result.exception}) {
        if (message->empty()) {
          continue;
        }
        if (!first_message) {
          json << ',';
        }
        first_message = false;
        json << '"' << json_escape(*message) << '"';
      }
    }
    json << "]}}\n";

    const std::string rendered = json.str();
    std::cout << rendered;
    if (!options.output.empty()) {
      std::ofstream file(options.output, std::ios::trunc);
      if (!file) {
        std::cerr << "strategy_engine_benchmark: cannot open output file: " << options.output << '\n';
        return 2;
      }
      file << rendered;
      if (!file) {
        std::cerr << "strategy_engine_benchmark: cannot write output file: " << options.output << '\n';
        return 2;
      }
    }
    return failed_rounds == 0 ? 0 : 1;
  } catch (const std::exception& error) {
    std::cout << "{\"schema\":\"" << kSchema << "\",\"error\":\"" << json_escape(error.what())
              << "\"}\n";
    std::cerr << "strategy_engine_benchmark: " << error.what() << '\n';
    return 2;
  } catch (...) {
    std::cout << "{\"schema\":\"" << kSchema
              << "\",\"error\":\"unknown exception\"}\n";
    std::cerr << "strategy_engine_benchmark: unknown exception\n";
    return 2;
  }
}
