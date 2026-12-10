#include "market/mmap_journal.h"
#include "oms/journal.h"
#include "oms/matching_engine_gateway.h"
#include "oms/oms.h"
#include "strat/market_feed.h"
#include "strat/runtime.h"

#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

int failures = 0;

void check(bool condition, const char* message) {
  if (!condition) {
    std::fprintf(stderr, "FAIL: %s\n", message);
    ++failures;
  }
}

constexpr const char* kInstrument = "IF.SYN";

md::MarketEvent quote(std::uint64_t sequence, std::int64_t bid, std::int64_t ask,
                      std::int64_t quantity = 4) {
  md::MarketEvent event{};
  event.protocol = md::Protocol::Custom;
  event.kind = md::EventKind::Quote;
  event.continuity = md::Continuity::Strict;
  event.session_state = md::SessionState::Streaming;
  event.instrument_id = 1;
  event.price_scale = 1;
  event.quantity_scale = 1;
  event.local_sequence = sequence;
  event.exchange_time_ns = static_cast<std::int64_t>(sequence) * 1'000'000;
  event.receive_time_ns = event.exchange_time_ns + 1'000;
  event.last_price = (bid + ask) / 2;
  event.depth = 1;
  event.bid_prices[0] = bid;
  event.ask_prices[0] = ask;
  event.bid_quantities[0] = quantity;
  event.ask_quantities[0] = quantity;
  event.upper_limit_price = 10'000;
  event.lower_limit_price = 1;
  return event;
}

std::vector<md::MarketEvent> events() {
  return {quote(1, 999, 1'001), quote(2, 999, 1'000), quote(3, 1'001, 1'002)};
}

strat::RuntimeConfig config() {
  strat::RuntimeConfig result;
  result.instrument_id = kInstrument;
  result.strategy_id = "round-trip";
  result.run_id = "matching-replay";
  result.instrument.id = kInstrument;
  result.instrument.tick_size = 1;
  result.instrument.lot_size = 1;
  result.instrument.reference_price = 1'000;
  result.instrument.lower_limit = 1;
  result.instrument.upper_limit = 10'000;
  result.instrument.require_market = true;
  result.risk.max_order_quantity = 100;
  result.risk.max_order_notional = 1'000'000'000LL;
  result.risk.allow_short = true;
  result.risk.require_market = true;
  result.risk.allow_replay_market = true;
  result.account.cash = 1'000'000;
  return result;
}

class RoundTripStrategy final : public strat::Strategy {
 public:
  void on_market(const strat::MarketView&, strat::StrategyContext& context) override {
    if (submitted_) {
      return;
    }
    submitted_ = true;
    oms::NewOrderCommand command;
    command.side = oms::Side::Buy;
    command.offset = oms::Offset::Open;
    command.price = 1'000;
    command.quantity = 4;
    buy_id_ = context.submit(command).order_id;
  }

  void on_trade(const oms::ExecutionReport& report, strat::StrategyContext& context) override {
    ++trades_;
    if (report.order_id == buy_id_ && report.cumulative_quantity == 4) {
      oms::NewOrderCommand command;
      command.side = oms::Side::Sell;
      command.offset = oms::Offset::CloseToday;
      command.price = 1'001;
      command.quantity = 4;
      sell_id_ = context.submit(command).order_id;
    }
  }

  bool submitted_{false};
  int trades_{0};
  std::string buy_id_;
  std::string sell_id_;
};

struct RunResult {
  strat::RunStats stats;
  std::uint64_t hash{0};
  std::vector<oms::Trade> trades;
  oms::Money cash{0};
  oms::Quantity position{0};
  int strategy_trades{0};
};

RunResult run(std::unique_ptr<strat::MarketFeed> feed) {
  auto strategy = std::make_unique<RoundTripStrategy>();
  RoundTripStrategy* const probe = strategy.get();
  oms::MatchingEngineGateway gateway({config().instrument});
  strat::Runtime runtime(config(), std::move(feed), gateway, std::move(strategy));
  RunResult result;
  result.stats = runtime.run();
  result.strategy_trades = probe->trades_;
  result.hash = runtime.oms().hash();
  result.trades = runtime.oms().state().trades;
  result.cash = runtime.oms().state().account.cash;
  const auto position = runtime.oms().state().account.positions.find(kInstrument);
  result.position = position == runtime.oms().state().account.positions.end()
                        ? 0
                        : position->second.net_quantity();
  return result;
}

void test_matching_round_trip() {
  const RunResult result = run(std::make_unique<strat::SyntheticFeed>(events()));
  if (result.stats.trade_reports != 2) {
    std::fprintf(stderr,
                 "round-trip detail: events=%llu orders=%llu reports=%llu accepted=%llu trades=%llu "
                 "rejected=%llu risk=%llu gateway=%llu cash=%lld position=%lld error=%s\n",
                 static_cast<unsigned long long>(result.stats.events),
                 static_cast<unsigned long long>(result.stats.orders_sent),
                 static_cast<unsigned long long>(result.stats.reports),
                 static_cast<unsigned long long>(result.stats.accepted_reports),
                 static_cast<unsigned long long>(result.stats.trade_reports),
                 static_cast<unsigned long long>(result.stats.rejected_reports),
                 static_cast<unsigned long long>(result.stats.risk_rejections),
                 static_cast<unsigned long long>(result.stats.gateway_failures),
                 static_cast<long long>(result.cash), static_cast<long long>(result.position),
                 result.stats.error.c_str());
  }
  check(result.stats.error.empty(), "matching runtime completes without an error");
  check(result.stats.events == 3, "all quotes are consumed");
  check(result.stats.orders_sent == 2, "buy and sell are both sent");
  check(result.stats.trade_reports == 2, "both execution trades reach the strategy");
  check(result.strategy_trades == 2, "granular trade callback runs twice");
  check(result.trades.size() == 2, "OMS persists both trades");
  check(result.cash == 1'000'004, "round trip realizes the grid spread");
  check(result.position == 0, "round trip finishes flat");
}

void test_repeat_and_shm_journal_equivalence() {
  const RunResult first = run(std::make_unique<strat::SyntheticFeed>(events()));
  const RunResult second = run(std::make_unique<strat::SyntheticFeed>(events()));
  check(first.hash == second.hash && first.trades == second.trades,
        "identical replay input produces identical trades and state hash");

  const std::string suffix = std::to_string(static_cast<long>(::getpid()));
  const std::filesystem::path journal =
      std::filesystem::temp_directory_path() / ("strategy_engine_matching_" + suffix);
  std::filesystem::remove_all(journal);
  md::SegmentJournalOptions journal_options;
  journal_options.directory = journal;
  journal_options.segment_bytes = md::kMmapSegmentMinBytes;
  {
    md::SegmentJournalWriter writer(journal_options, md::SegmentStreamKind::Normalized, 0, 1);
    check(writer.ok(), "normalized journal writer opens");
    for (const auto& event : events()) {
      check(writer.append_normalized(event), "normalized event is appended");
    }
    writer.close();
  }
  const RunResult from_journal = run(std::make_unique<strat::JournalFeed>(journal));
  check(from_journal.hash == first.hash && from_journal.trades == first.trades,
        "journal replay matches in-memory replay");

  const std::string shm_name = "strategy_engine_matching_" + suffix;
  md::distribution::ShmChannelWriter writer(shm_name, 8);
  for (const auto& event : events()) {
    check(writer.publish(event), "SHM event is published");
  }
  const RunResult from_shm =
      run(std::make_unique<strat::ShmFeed>(shm_name, strat::FeedOptions{}, true));
  check(from_shm.stats.error.empty(), "strict SHM replay completes");
  check(from_shm.hash == first.hash && from_shm.trades == first.trades,
        "SHM and journal replay have identical business state");
  std::filesystem::remove_all(journal);
}

}  // namespace

int main() {
  test_matching_round_trip();
  test_repeat_and_shm_journal_equivalence();
  if (failures != 0) {
    std::fprintf(stderr, "%d matching runtime check(s) failed\n", failures);
    return 1;
  }
  std::printf("strategy engine matching runtime tests passed\n");
  return 0;
}
