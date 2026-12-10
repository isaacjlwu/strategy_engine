#include "oms/journal.h"
#include "oms/matching_engine_gateway.h"
#include "oms/oms.h"
#include "strat/runtime.h"
#include "strat/strategies.h"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <stdexcept>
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

md::MarketEvent quote(std::uint64_t sequence, std::int64_t bid, std::int64_t ask) {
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
  event.bid_quantities[0] = 4;
  event.ask_quantities[0] = 4;
  event.upper_limit_price = 10'000;
  event.lower_limit_price = 1;
  return event;
}

std::vector<md::MarketEvent> events() {
  return {quote(1, 999, 1'001), quote(2, 999, 1'000)};
}

class StatefulStrategy final : public strat::Strategy {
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
    (void)context.submit(command);
  }

  std::vector<std::byte> capture_snapshot() const override {
    return {submitted_ ? std::byte{1} : std::byte{0}};
  }

  void restore_snapshot(const std::vector<std::byte>& data) override {
    if (data.size() != 1 || (data[0] != std::byte{0} && data[0] != std::byte{1})) {
      throw std::invalid_argument("invalid stateful strategy snapshot");
    }
    submitted_ = data[0] == std::byte{1};
    restored_ = true;
  }

  bool submitted_{false};
  bool restored_{false};
};

strat::RuntimeConfig config(const std::filesystem::path& root, bool recover) {
  strat::RuntimeConfig result;
  result.instrument_id = kInstrument;
  result.strategy_id = "stateful";
  result.run_id = "recovery-run";
  result.instrument.id = kInstrument;
  result.instrument.tick_size = 1;
  result.instrument.lot_size = 1;
  result.instrument.reference_price = 1'000;
  result.instrument.lower_limit = 1;
  result.instrument.upper_limit = 10'000;
  result.instrument.require_market = true;
  result.risk.max_order_quantity = 100;
  result.risk.max_order_notional = 1'000'000'000LL;
  result.risk.require_market = true;
  result.risk.allow_replay_market = true;
  result.account.cash = 1'000'000;
  result.snapshot_directory = root;
  result.recovery_journal = root / "oms.journal";
  result.recover = recover;
  return result;
}

struct Result {
  strat::RunStats stats;
  std::uint64_t hash{0};
  std::size_t orders{0};
  oms::Money cash{0};
  oms::OmsState state;
  bool restored{false};
};

Result run(const std::filesystem::path& root, bool recover) {
  auto strategy = std::make_unique<StatefulStrategy>();
  StatefulStrategy* probe = strategy.get();
  oms::MatchingEngineGateway gateway({config(root, recover).instrument});
  auto journal = std::make_unique<oms::FileJournal>(root / "oms.journal", oms::JournalMode::Sync);
  strat::Runtime runtime(config(root, recover), std::make_unique<strat::SyntheticFeed>(events()),
                         gateway, std::move(strategy), std::move(journal));
  Result result;
  result.stats = runtime.run();
  result.hash = runtime.oms().hash();
  result.orders = runtime.oms().state().orders.size();
  result.cash = runtime.oms().state().account.cash;
  result.state = runtime.oms().state();
  result.restored = probe->restored_;
  return result;
}

struct GridResult {
  strat::RunStats stats;
  std::uint64_t hash{0};
  std::size_t orders{0};
  oms::OmsState state;
  std::vector<std::byte> strategy_snapshot;
};

GridResult run_grid(const std::filesystem::path& root, bool recover) {
  strat::RuntimeConfig runtime_config = config(root, recover);
  runtime_config.strategy_id = "grid";
  runtime_config.risk.allow_short = true;

  strat::GridParams params;
  params.instrument_id = kInstrument;
  params.lower = 900;
  params.upper = 1'100;
  params.step = 100;
  params.quantity = 4;
  params.max_long = 8;
  params.max_short = 8;
  params.max_active_orders = 2;
  params.reference_price = 1'000;

  oms::MatchingEngineGateway gateway({runtime_config.instrument});
  auto journal = std::make_unique<oms::FileJournal>(root / "oms.journal", oms::JournalMode::Sync);
  strat::Runtime runtime(runtime_config, std::make_unique<strat::SyntheticFeed>(events()), gateway,
                         std::make_unique<strat::GridStrategy>(params), std::move(journal));
  GridResult result;
  result.stats = runtime.run();
  result.hash = runtime.oms().hash();
  result.orders = runtime.oms().state().orders.size();
  result.state = runtime.oms().state();
  std::ifstream input(root / "strategy.snapshot", std::ios::binary | std::ios::ate);
  const std::streamsize size = input.tellg();
  check(size >= 0, "grid snapshot size can be read");
  result.strategy_snapshot.resize(size >= 0 ? static_cast<std::size_t>(size) : 0);
  input.seekg(0);
  if (size > 0) {
    input.read(reinterpret_cast<char*>(result.strategy_snapshot.data()), size);
  }
  return result;
}

void test_grid_recovery_preserves_live_orders() {
  const std::filesystem::path root = std::filesystem::temp_directory_path() /
      ("strategy_engine_grid_recovery_" + std::to_string(static_cast<long>(::getpid())));
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root);
  const GridResult initial = run_grid(root, false);
  check(initial.stats.error.empty(), "initial grid snapshot run succeeds");
  check(initial.stats.orders_sent == 2 && initial.orders == 2,
        "initial grid run creates exactly two resting orders");
  check(!initial.strategy_snapshot.empty(), "grid strategy writes a nonempty snapshot");

  const GridResult recovered = run_grid(root, true);
  check(recovered.stats.error.empty(), "recovered grid run succeeds");
  check(recovered.stats.stale_events == 2, "grid recovery skips the saved market prefix");
  check(recovered.stats.orders_sent == 0 && recovered.orders == initial.orders,
        "grid recovery neither duplicates nor loses live orders");
  check(recovered.state.orders == initial.state.orders &&
            recovered.state.account == initial.state.account &&
            recovered.state.trades == initial.state.trades,
        "grid recovery preserves business orders, account, and trades");
  check(recovered.state.reconcile_required.size() == 2 && recovered.state.kill_switch.global,
        "missing recovered broker orders fail closed instead of being resubmitted");
  check(recovered.strategy_snapshot == initial.strategy_snapshot,
        "grid recovery preserves cursors and live order mappings");
  std::filesystem::remove_all(root);
}

void test_recovery_is_idempotent() {
  const std::filesystem::path root = std::filesystem::temp_directory_path() /
      ("strategy_engine_recovery_" + std::to_string(static_cast<long>(::getpid())));
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root);
  const Result initial = run(root, false);
  check(initial.stats.error.empty(), "initial snapshot run succeeds");
  check(initial.stats.orders_sent == 1 && initial.orders == 1, "initial run sends one order");
  check(initial.stats.trade_reports == 1 && initial.cash == 996'000,
        "initial order is filled before snapshot");
  check(std::filesystem::exists(root / "engine.manifest"), "snapshot manifest is committed");

  const Result recovered = run(root, true);
  check(recovered.stats.error.empty(), "recovered run succeeds");
  check(recovered.restored, "strategy state is restored");
  check(recovered.stats.recovery_restore_ns > 0 &&
            recovered.stats.recovery_ready_ns >= recovered.stats.recovery_restore_ns,
        "recovery measures restore and strategy-ready durations separately");
  check(initial.stats.recovery_restore_ns == 0 && initial.stats.recovery_ready_ns == 0,
        "normal runs do not report synthetic recovery durations");
  check(recovered.stats.stale_events == 2, "recovered feed resumes after the saved sequences");
  check(recovered.stats.orders_sent == 0 && recovered.orders == 1,
        "recovery does not duplicate the completed order");
  check(recovered.state.orders == initial.state.orders &&
            recovered.state.trades == initial.state.trades &&
            recovered.state.account == initial.state.account && recovered.cash == initial.cash,
        "recovery preserves orders, trades, positions, and cash");
  check(recovered.hash != initial.hash && recovered.state.snapshot_health != initial.state.snapshot_health,
        "post-recovery reconciliation updates operational health without replaying business state");

  {
    std::ifstream input(root / "engine.manifest");
    std::string contents((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    const auto key = contents.find("config_hash=");
    check(key != std::string::npos, "manifest contains a configuration fingerprint");
    if (key != std::string::npos) {
      const auto digit = key + std::string("config_hash=").size();
      contents[digit] = contents[digit] == '0' ? '1' : '0';
      std::ofstream output(root / "engine.manifest", std::ios::trunc);
      output << contents;
    }
  }
  bool rejected = false;
  try {
    (void)run(root, true);
  } catch (const std::exception&) {
    rejected = true;
  }
  check(rejected, "configuration fingerprint mismatch fails closed");
  std::filesystem::remove_all(root);
}

}  // namespace

int main() {
  test_recovery_is_idempotent();
  test_grid_recovery_preserves_live_orders();
  if (failures != 0) {
    std::fprintf(stderr, "%d recovery check(s) failed\n", failures);
    return 1;
  }
  std::printf("strategy engine recovery tests passed\n");
  return 0;
}
