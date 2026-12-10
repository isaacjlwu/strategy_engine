#include "oms/journal.h"
#include "oms/matching_engine_gateway.h"
#include "oms/oms.h"
#include "strat/market_feed.h"
#include "strat/runtime.h"
#include "strat/strategies.h"

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

struct Options {
  std::string feed{"synthetic:500"};
  std::string strategy{"maker"};
  std::string instrument{"IF.SYN"};
  std::string gateway{"simulated"};
  std::string run_id{"run-1"};
  std::uint32_t price_scale{0};
  std::uint32_t market_instrument{1};
  std::uint32_t source_id{0};
  oms::TimeNs bar_period_ns{0};

  oms::Price tick{1};
  oms::Quantity lot{1};
  oms::Price reference{1000};
  oms::Price lower{1};
  oms::Price upper{0};
  oms::Money cash{1'000'000'000};
  oms::Quantity max_order_quantity{10};
  oms::Money max_order_notional{10'000'000'000LL};

  oms::Quantity quantity{1};
  oms::Price edge_ticks{0};
  oms::Quantity max_inventory{5};
  std::uint32_t fast_period{3};
  std::uint32_t slow_period{8};

  oms::Price grid_lower{900};
  oms::Price grid_upper{1100};
  oms::Price grid_step{10};
  oms::Quantity grid_max_long{10};
  oms::Quantity grid_max_short{10};
  std::uint32_t grid_max_active{16};
  bool grid_cancel_on_stop{false};

  oms::TimeNs market_max_age_ns{5'000'000'000LL};
  std::string journal_path;
  std::string snapshot_directory;
  bool recover{false};
};

std::int64_t parse_i64(const std::string& text, const char* name) {
  std::size_t consumed = 0;
  const std::int64_t value = std::stoll(text, &consumed, 0);
  if (consumed != text.size()) {
    throw std::runtime_error(std::string("invalid number for ") + name + ": " + text);
  }
  return value;
}

std::uint32_t parse_u32(const std::string& text, const char* name) {
  const std::int64_t value = parse_i64(text, name);
  if (value < 0 || static_cast<std::uint64_t>(value) > std::numeric_limits<std::uint32_t>::max()) {
    throw std::runtime_error(std::string(name) + " must be an unsigned 32-bit integer");
  }
  return static_cast<std::uint32_t>(value);
}

Options parse(int argc, char** argv) {
  Options options;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    const auto next = [&]() -> std::string {
      if (index + 1 >= argc) {
        throw std::runtime_error("missing value for " + argument);
      }
      return argv[++index];
    };
    if (argument == "--feed") {
      options.feed = next();
    } else if (argument == "--strategy") {
      options.strategy = next();
    } else if (argument == "--instrument") {
      options.instrument = next();
    } else if (argument == "--gateway") {
      options.gateway = next();
    } else if (argument == "--run-id") {
      options.run_id = next();
    } else if (argument == "--market-instrument") {
      options.market_instrument = parse_u32(next(), "market-instrument");
    } else if (argument == "--source-id") {
      options.source_id = parse_u32(next(), "source-id");
    } else if (argument == "--bar-period-ns") {
      options.bar_period_ns = parse_i64(next(), "bar-period-ns");
    } else if (argument == "--price-scale") {
      options.price_scale = parse_u32(next(), "price-scale");
    } else if (argument == "--tick") {
      options.tick = parse_i64(next(), "tick");
    } else if (argument == "--lot") {
      options.lot = parse_i64(next(), "lot");
    } else if (argument == "--reference") {
      options.reference = parse_i64(next(), "reference");
    } else if (argument == "--lower") {
      options.lower = parse_i64(next(), "lower");
    } else if (argument == "--upper") {
      options.upper = parse_i64(next(), "upper");
    } else if (argument == "--cash") {
      options.cash = parse_i64(next(), "cash");
    } else if (argument == "--max-order-qty") {
      options.max_order_quantity = parse_i64(next(), "max-order-qty");
    } else if (argument == "--max-order-notional") {
      options.max_order_notional = parse_i64(next(), "max-order-notional");
    } else if (argument == "--qty") {
      options.quantity = parse_i64(next(), "qty");
    } else if (argument == "--edge-ticks") {
      options.edge_ticks = parse_i64(next(), "edge-ticks");
    } else if (argument == "--max-inventory") {
      options.max_inventory = parse_i64(next(), "max-inventory");
    } else if (argument == "--fast") {
      options.fast_period = parse_u32(next(), "fast");
    } else if (argument == "--slow") {
      options.slow_period = parse_u32(next(), "slow");
    } else if (argument == "--grid-lower") {
      options.grid_lower = parse_i64(next(), "grid-lower");
    } else if (argument == "--grid-upper") {
      options.grid_upper = parse_i64(next(), "grid-upper");
    } else if (argument == "--grid-step") {
      options.grid_step = parse_i64(next(), "grid-step");
    } else if (argument == "--grid-max-long") {
      options.grid_max_long = parse_i64(next(), "grid-max-long");
    } else if (argument == "--grid-max-short") {
      options.grid_max_short = parse_i64(next(), "grid-max-short");
    } else if (argument == "--grid-max-active") {
      options.grid_max_active = parse_u32(next(), "grid-max-active");
    } else if (argument == "--grid-cancel-on-stop") {
      options.grid_cancel_on_stop = true;
    } else if (argument == "--market-max-age-ns") {
      options.market_max_age_ns = parse_i64(next(), "market-max-age-ns");
    } else if (argument == "--journal") {
      options.journal_path = next();
    } else if (argument == "--snapshot-dir") {
      options.snapshot_directory = next();
    } else if (argument == "--recover") {
      options.recover = true;
    } else {
      throw std::runtime_error("unknown option: " + argument);
    }
  }
  return options;
}

std::string json_escape(std::string_view value) {
  constexpr char hex[] = "0123456789abcdef";
  std::string escaped;
  for (const char raw : value) {
    const auto byte = static_cast<unsigned char>(raw);
    if (byte == '"' || byte == '\\') {
      escaped.push_back('\\');
      escaped.push_back(static_cast<char>(byte));
    } else if (byte == '\n') {
      escaped += "\\n";
    } else if (byte == '\r') {
      escaped += "\\r";
    } else if (byte == '\t') {
      escaped += "\\t";
    } else if (byte < 0x20) {
      escaped += "\\u00";
      escaped.push_back(hex[byte >> 4]);
      escaped.push_back(hex[byte & 0x0f]);
    } else {
      escaped.push_back(static_cast<char>(byte));
    }
  }
  return escaped;
}

std::vector<md::MarketEvent> make_synthetic(std::size_t count, std::int64_t start_price,
                                            std::uint64_t seed) {
  std::mt19937_64 random(seed);
  std::uniform_int_distribution<int> step(-1, 1);
  std::vector<md::MarketEvent> events;
  events.reserve(count);
  std::int64_t price = start_price > 2 ? start_price : 3;
  for (std::size_t index = 0; index < count; ++index) {
    price += step(random);
    if (price < 2) {
      price = 2;
    }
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
    event.last_price = price;
    event.depth = 3;
    for (std::size_t level = 0; level < 3; ++level) {
      event.bid_prices[level] = price - static_cast<std::int64_t>(level) - 1;
      event.ask_prices[level] = price + static_cast<std::int64_t>(level) + 1;
      event.bid_quantities[level] = 10;
      event.ask_quantities[level] = 10;
    }
    event.upper_limit_price = price * 2;
    event.lower_limit_price = 1;
    events.push_back(event);
  }
  return events;
}

std::unique_ptr<strat::MarketFeed> build_feed(const Options& options, strat::FeedOptions feed,
                                              std::size_t* synthetic_count) {
  const std::string& source = options.feed;
  if (source.rfind("journal:", 0) == 0) {
    return std::make_unique<strat::JournalFeed>(source.substr(8), feed);
  }
  if (source.rfind("shm-replay:", 0) == 0) {
    return std::make_unique<strat::ShmFeed>(source.substr(11), feed, true);
  }
  if (source.rfind("shm:", 0) == 0) {
    return std::make_unique<strat::ShmFeed>(source.substr(4), feed);
  }
  if (source.rfind("synthetic", 0) == 0) {
    std::size_t count = 500;
    const auto separator = source.find(':');
    if (separator != std::string::npos) {
      count = static_cast<std::size_t>(parse_i64(source.substr(separator + 1), "synthetic count"));
    }
    *synthetic_count = count;
    return std::make_unique<strat::SyntheticFeed>(
        make_synthetic(count, options.reference, 20261210), feed);
  }
  throw std::runtime_error("unknown feed: " + source);
}

std::unique_ptr<strat::Strategy> build_strategy(const Options& options) {
  if (options.strategy == "maker") {
    strat::MakerParams params;
    params.instrument_id = options.instrument;
    params.tick = options.tick;
    params.quantity = options.quantity;
    params.edge_ticks = options.edge_ticks;
    params.max_inventory = options.max_inventory;
    return std::make_unique<strat::MakerStrategy>(params);
  }
  if (options.strategy == "momentum") {
    strat::MomentumParams params;
    params.instrument_id = options.instrument;
    params.tick = options.tick;
    params.quantity = options.quantity;
    params.fast_period = options.fast_period;
    params.slow_period = options.slow_period;
    return std::make_unique<strat::MomentumStrategy>(params);
  }
  if (options.strategy == "grid") {
    strat::GridParams params;
    params.instrument_id = options.instrument;
    params.lower = options.grid_lower;
    params.upper = options.grid_upper;
    params.step = options.grid_step;
    params.tick = options.tick;
    params.lot = options.lot;
    params.quantity = options.quantity;
    params.max_long = options.grid_max_long;
    params.max_short = options.grid_max_short;
    params.max_active_orders = options.grid_max_active;
    params.reference_price = options.reference;
    params.cancel_on_stop = options.grid_cancel_on_stop;
    return std::make_unique<strat::GridStrategy>(params);
  }
  throw std::runtime_error("unknown strategy: " + options.strategy);
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const Options options = parse(argc, argv);
    if (options.source_id > std::numeric_limits<std::uint16_t>::max()) {
      throw std::runtime_error("source-id exceeds the market protocol range");
    }

    oms::Instrument instrument;
    instrument.id = options.instrument;
    instrument.tick_size = options.tick;
    instrument.lot_size = options.lot;
    instrument.reference_price = options.reference;
    instrument.lower_limit = options.lower;
    instrument.upper_limit = options.upper;
    instrument.require_market = true;
    instrument.market_max_age_ns = options.market_max_age_ns;

    strat::FeedOptions feed_options;
    feed_options.price_scale = options.price_scale;
    std::size_t synthetic_count = 0;
    std::unique_ptr<strat::MarketFeed> feed = build_feed(options, feed_options, &synthetic_count);
    const bool replay = feed->replay();

    oms::RiskConfig risk;
    risk.max_order_quantity = options.max_order_quantity;
    risk.max_order_notional = options.max_order_notional;
    risk.allow_short = true;
    risk.require_market = true;
    risk.allow_replay_market = replay;
    risk.market_max_age_ns = replay ? 0 : options.market_max_age_ns;

    oms::Account account;
    account.cash = options.cash;

    strat::RuntimeConfig config;
    config.instrument_id = options.instrument;
    config.market_instrument_id = options.market_instrument;
    config.source_id = static_cast<std::uint16_t>(options.source_id);
    config.run_id = options.run_id;
    config.bar_period_ns = options.bar_period_ns;
    config.snapshot_directory = options.snapshot_directory;
    config.recovery_journal = options.journal_path;
    config.recover = options.recover;
    config.strategy_id = "strategy-" + options.strategy;
    config.owner_id = "strategy-owner";
    config.account_id = "strategy-account";
    config.instrument = instrument;
    config.risk = risk;
    config.account = account;

    std::unique_ptr<oms::Journal> journal;
    if (!options.journal_path.empty()) {
      journal = std::make_unique<oms::FileJournal>(std::filesystem::path(options.journal_path),
                                                   oms::JournalMode::Sync);
    }

    std::unique_ptr<oms::TradeGateway> gateway;
    if (options.gateway == "matching") {
      gateway = std::make_unique<oms::MatchingEngineGateway>(std::vector<oms::Instrument>{instrument});
    } else if (options.gateway == "simulated") {
      gateway = std::make_unique<oms::SimulatedGateway>(20261210);
    } else {
      throw std::runtime_error("unknown gateway: " + options.gateway);
    }
    strat::Runtime runtime(config, std::move(feed), *gateway, build_strategy(options),
                           std::move(journal));
    const strat::RunStats stats = runtime.run();

    const oms::OmsState& state = runtime.oms().state();
    const auto position = state.account.positions.find(options.instrument);
    const oms::Quantity net = position == state.account.positions.end()
                                  ? 0
                                  : position->second.long_quantity() -
                                        position->second.short_quantity();

    std::cout << "{\"feed\":\"" << json_escape(options.feed) << "\",\"strategy\":\""
              << json_escape(options.strategy) << "\",\"gateway\":\"" << json_escape(options.gateway)
              << "\",\"run_id\":\"" << json_escape(options.run_id) << "\",\"events\":" << stats.events
              << ",\"filtered_events\":" << stats.filtered_events
              << ",\"stale_events\":" << stats.stale_events << ",\"bars\":" << stats.bars
              << ",\"reports\":" << stats.reports << ",\"submissions\":" << stats.submissions
              << ",\"orders_sent\":" << stats.orders_sent
              << ",\"accepted_reports\":" << stats.accepted_reports
              << ",\"trade_reports\":" << stats.trade_reports
              << ",\"rejected_reports\":" << stats.rejected_reports
              << ",\"risk_rejections\":" << stats.risk_rejections
              << ",\"gateway_failures\":" << stats.gateway_failures
              << ",\"duplicate_commands\":" << stats.duplicate_commands
              << ",\"market_rejections\":" << stats.market_rejections
              << ",\"feed_errors\":" << stats.feed_errors
              << ",\"strategy_errors\":" << stats.strategy_errors
              << ",\"queue_errors\":" << stats.queue_errors
              << ",\"recovery_restore_ns\":" << stats.recovery_restore_ns
              << ",\"recovery_ready_ns\":" << stats.recovery_ready_ns
              << ",\"orders\":" << state.orders.size()
              << ",\"trades\":" << state.trades.size() << ",\"position\":" << net
              << ",\"cash\":" << state.account.cash << ",\"state_hash\":" << runtime.oms().hash()
              << ",\"error\":\"" << json_escape(stats.error) << "\"}\n";
    (void)synthetic_count;
    return stats.error.empty() ? 0 : 1;
  } catch (const std::exception& error) {
    std::cerr << "strategy_engine_live: " << error.what() << '\n';
    return 2;
  }
}
