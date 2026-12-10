#include "oms/gateway.h"
#include "oms/oms.h"
#include "strat/market_feed.h"
#include "strat/runtime.h"
#include "strat/strategies.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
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

constexpr const char* kInstrument = "IF.GRID";

strat::GridParams grid_params() {
  strat::GridParams params;
  params.instrument_id = kInstrument;
  params.lower = 90;
  params.upper = 110;
  params.step = 10;
  params.tick = 1;
  params.lot = 1;
  params.quantity = 2;
  params.max_long = 10;
  params.max_short = 10;
  params.max_active_orders = 8;
  params.reference_price = 100;
  return params;
}

md::MarketEvent quote_event(std::uint64_t sequence) {
  md::MarketEvent event{};
  const std::int64_t price = 100 + static_cast<std::int64_t>(sequence % 3) - 1;
  event.protocol = md::Protocol::Custom;
  event.kind = md::EventKind::Quote;
  event.continuity = md::Continuity::Strict;
  event.session_state = md::SessionState::Streaming;
  event.source_id = 0;
  event.instrument_id = 1;
  event.price_scale = 1;
  event.quantity_scale = 1;
  event.local_sequence = sequence;
  event.exchange_time_ns = static_cast<std::int64_t>(sequence) * 1'000'000;
  event.receive_time_ns = event.exchange_time_ns + 1'000;
  event.last_price = price;
  event.depth = 1;
  event.bid_prices[0] = price - 1;
  event.ask_prices[0] = price + 1;
  event.bid_quantities[0] = 100;
  event.ask_quantities[0] = 100;
  event.upper_limit_price = 10'000;
  event.lower_limit_price = 1;
  return event;
}

std::vector<md::MarketEvent> market_events(int count) {
  std::vector<md::MarketEvent> events;
  for (int index = 1; index <= count; ++index) {
    events.push_back(quote_event(static_cast<std::uint64_t>(index)));
  }
  return events;
}

strat::RuntimeConfig runtime_config(oms::Quantity max_order_quantity) {
  strat::RuntimeConfig config;
  config.instrument_id = kInstrument;
  config.strategy_id = "grid";
  config.instrument.id = kInstrument;
  config.instrument.tick_size = 1;
  config.instrument.lot_size = 1;
  config.instrument.reference_price = 100;
  config.instrument.lower_limit = 1;
  config.instrument.upper_limit = 10'000;
  config.instrument.require_market = true;
  config.risk.max_order_quantity = max_order_quantity;
  config.risk.max_order_notional = 1'000'000'000'000LL;
  config.risk.allow_short = true;
  config.risk.require_market = true;
  config.risk.allow_replay_market = true;
  config.risk.market_max_age_ns = 0;
  config.account.cash = 1'000'000'000LL;
  config.idle_sleep_ns = 0;
  return config;
}

struct Fixture {
  explicit Fixture(strat::GridParams params, int event_count = 4,
                   oms::Quantity max_order_quantity = 100, bool auto_accept = true,
                   bool auto_cancel = true)
      : gateway(17),
        strategy(std::make_unique<strat::GridStrategy>(std::move(params))),
        grid(strategy.get()),
        runtime(runtime_config(max_order_quantity),
                std::make_unique<strat::SyntheticFeed>(market_events(event_count)), gateway,
                std::move(strategy)) {
    gateway.set_auto_accept(auto_accept);
    gateway.set_auto_cancel(auto_cancel);
    stats = runtime.run();
  }

  oms::SimulatedGateway gateway;
  std::unique_ptr<strat::GridStrategy> strategy;
  strat::GridStrategy* grid;
  strat::Runtime runtime;
  strat::RunStats stats;
};

void drain_reports(Fixture& fixture) {
  for (int attempt = 0; attempt < 32; ++attempt) {
    if (fixture.runtime.pump_reports() == 0) {
      return;
    }
  }
  check(false, "report queue drains without continuous new work");
}

std::string only_order(strat::GridStrategy& grid, oms::Price price, oms::Side side) {
  const std::vector<std::string> ids = grid.orders_at(price, side);
  check(ids.size() == 1, "grid level has exactly one requested order");
  return ids.empty() ? std::string{} : ids.front();
}

void check_order(Fixture& fixture, const std::string& order_id, oms::Price price, oms::Side side,
                 oms::Quantity quantity) {
  const oms::Order* order = fixture.runtime.context().find_order(order_id);
  check(order != nullptr, "grid order is available through the context");
  if (order != nullptr) {
    check(order->command.price == price, "grid order uses its fixed price level");
    check(order->command.side == side, "grid order uses the requested side");
    check(order->command.quantity == quantity, "grid order quantity matches the fill increment");
  }
}

void emit_trade(Fixture& fixture, const std::string& order_id, const std::string& report_id,
                oms::Quantity cumulative, oms::Quantity last, oms::Quantity leaves,
                oms::Price price, bool poss_dup = false) {
  oms::ExecutionReport report;
  report.report_id = report_id;
  report.order_id = order_id;
  report.type = oms::ReportType::Trade;
  report.cumulative_quantity = cumulative;
  report.last_quantity = last;
  report.leaves_quantity = leaves;
  report.last_price = price;
  report.timestamp_ns = 50'000'000;
  report.trade_id = report_id;
  report.poss_dup = poss_dup;
  fixture.gateway.emit(report);
  drain_reports(fixture);
}

void test_invalid_parameters() {
  const auto invalid = [](strat::GridParams params) {
    try {
      strat::GridStrategy grid(std::move(params));
      (void)grid;
    } catch (const std::invalid_argument&) {
      return true;
    }
    return false;
  };

  strat::GridParams params = grid_params();
  params.lower = params.upper;
  check(invalid(params), "equal grid bounds are rejected");
  params = grid_params();
  params.lower = 0;
  check(invalid(params), "nonpositive grid bound is rejected");
  params = grid_params();
  params.step = 0;
  check(invalid(params), "zero grid step is rejected");
  params = grid_params();
  params.tick = 3;
  check(invalid(params), "tick-misaligned bounds and step are rejected");
  params = grid_params();
  params.upper = 115;
  check(invalid(params), "upper bound must align to the grid step");
  params = grid_params();
  params.lot = 2;
  params.quantity = 3;
  check(invalid(params), "quantity must align to lot");
  params = grid_params();
  params.max_long = -1;
  check(invalid(params), "negative inventory limit is rejected");
  params = grid_params();
  params.max_active_orders = 0;
  check(invalid(params), "zero active-order limit is rejected");
  params = grid_params();
  params.reference_price = 111;
  check(invalid(params), "out-of-range reference price is rejected");

  params = grid_params();
  params.lower = 1;
  params.upper = std::numeric_limits<oms::Price>::max();
  params.step = params.upper - 1;
  params.reference_price = params.upper - 1;
  try {
    strat::GridStrategy grid(params);
    check(grid.orders_at(1, oms::Side::Buy).empty(), "large valid grid constructs without overflow");
  } catch (const std::invalid_argument&) {
    check(false, "large aligned grid does not overflow validation");
  }
}

void test_safe_parameter_updates() {
  strat::GridParams params = grid_params();
  params.lot = 2;
  params.quantity = 2;
  params.max_long = 4;
  params.max_short = 4;
  strat::GridStrategy grid(params);

  check(grid.set_parameter("quantity", 4).ok(), "aligned quantity can be updated");
  check(grid.params().quantity == 4, "quantity update is visible through its getter");
  check(!grid.set_parameter("quantity", 3).ok(), "lot-misaligned quantity update is rejected");
  check(grid.set_parameter("max_long", 6).ok(), "aligned long inventory can be updated");
  check(grid.set_parameter("max_short", 2).ok(), "aligned short inventory can be updated");
  check(!grid.set_parameter("max_short", -2).ok(), "negative inventory update is rejected");
  check(grid.set_parameter("max_active_orders", 3).ok(), "active-order capacity can be updated");
  check(!grid.set_parameter("step", 20).ok(), "fixed grid geometry is immutable");
}

void test_initial_two_sided_orders_and_fixed_levels() {
  strat::GridParams params = grid_params();
  params.lower = 80;
  params.upper = 120;
  params.max_long = 4;
  params.max_short = 4;
  params.max_active_orders = 4;
  Fixture fixture(params, 6);

  check(fixture.stats.error.empty(), "grid runtime completes without an error");
  check(fixture.stats.submissions == 4, "all initial grid levels are submitted once");
  check(fixture.grid->active_order_count() == 4, "initial active-order cap is respected");
  check(!only_order(*fixture.grid, 90, oms::Side::Buy).empty(), "nearest lower grid buys");
  check(!only_order(*fixture.grid, 80, oms::Side::Buy).empty(), "outer lower grid buys");
  check(!only_order(*fixture.grid, 110, oms::Side::Sell).empty(), "nearest upper grid sells");
  check(!only_order(*fixture.grid, 120, oms::Side::Sell).empty(), "outer upper grid sells");
  check(fixture.grid->orders_at(100, oms::Side::Buy).empty() &&
            fixture.grid->orders_at(100, oms::Side::Sell).empty(),
        "reference level is not double quoted");
}

void test_active_exposure_enforces_inventory_caps() {
  strat::GridParams params = grid_params();
  params.lower = 80;
  params.upper = 120;
  params.max_long = 2;
  params.max_short = 2;
  params.max_active_orders = 4;
  Fixture fixture(params, 6);

  check(fixture.stats.submissions == 2, "active order exposure prevents further inventory");
  check(fixture.grid->active_order_count() == 2, "only inventory-compliant orders remain active");
  check(!only_order(*fixture.grid, 90, oms::Side::Buy).empty(), "first buy uses the long capacity");
  check(!only_order(*fixture.grid, 110, oms::Side::Sell).empty(), "first sell uses short capacity");
  check(fixture.grid->orders_at(80, oms::Side::Buy).empty(), "second buy would exceed long cap");
  check(fixture.grid->orders_at(120, oms::Side::Sell).empty(), "second sell would exceed short cap");
}

void test_buy_fill_pairs_adjacent_sell() {
  Fixture fixture(grid_params());
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);
  emit_trade(fixture, buy, "buy-fill", 2, 2, 0, 90);

  check(fixture.runtime.context().net_position() == 2, "buy fill updates net inventory");
  check(!fixture.grid->has_order(buy), "fully filled buy mapping is retired");
  const std::string paired = only_order(*fixture.grid, 100, oms::Side::Sell);
  check_order(fixture, paired, 100, oms::Side::Sell, 2);
  check(fixture.runtime.context().submissions() == 3, "buy fill creates exactly one paired sell");

  emit_trade(fixture, buy, "buy-fill", 2, 2, 0, 90, true);
  check(fixture.grid->orders_at(100, oms::Side::Sell).size() == 1,
        "duplicate terminal fill does not create another sell");
  check(fixture.runtime.context().submissions() == 3, "duplicate fill does not submit again");
}

void test_sell_fill_pairs_adjacent_buy() {
  Fixture fixture(grid_params());
  const std::string sell = only_order(*fixture.grid, 110, oms::Side::Sell);
  emit_trade(fixture, sell, "sell-fill", 2, 2, 0, 110);

  check(fixture.runtime.context().net_position() == -2, "sell fill updates net inventory");
  check(!fixture.grid->has_order(sell), "fully filled sell mapping is retired");
  const std::string paired = only_order(*fixture.grid, 100, oms::Side::Buy);
  check_order(fixture, paired, 100, oms::Side::Buy, 2);
  check(fixture.runtime.context().submissions() == 3, "sell fill creates exactly one paired buy");
}

void test_partial_and_duplicate_fills_preserve_child_mappings() {
  strat::GridParams params = grid_params();
  params.quantity = 4;
  params.max_long = 12;
  params.max_short = 12;
  Fixture fixture(params);
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);

  emit_trade(fixture, buy, "partial-1", 1, 1, 3, 90);
  std::vector<std::string> children = fixture.grid->orders_at(100, oms::Side::Sell);
  check(children.size() == 1, "first partial fill creates one child");
  if (children.size() == 1) {
    check_order(fixture, children.front(), 100, oms::Side::Sell, 1);
  }
  emit_trade(fixture, buy, "partial-1", 1, 1, 3, 90, true);
  check(fixture.grid->orders_at(100, oms::Side::Sell).size() == 1,
        "repeated cumulative partial fill is idempotent");

  emit_trade(fixture, buy, "partial-2", 3, 2, 1, 90);
  children = fixture.grid->orders_at(100, oms::Side::Sell);
  check(children.size() == 2, "cumulative increment creates a second distinct child");
  check(fixture.grid->has_order(buy), "partially filled parent retains its mapping");

  emit_trade(fixture, buy, "partial-3", 4, 1, 0, 90);
  children = fixture.grid->orders_at(100, oms::Side::Sell);
  check(children.size() == 3, "final increment creates its own child without overwriting");
  check(!fixture.grid->has_order(buy), "filled parent mapping is retired after final increment");
  std::vector<oms::Quantity> quantities;
  for (const std::string& child : children) {
    const oms::Order* order = fixture.runtime.context().find_order(child);
    if (order != nullptr) {
      quantities.push_back(order->command.quantity);
    }
  }
  std::sort(quantities.begin(), quantities.end());
  check(quantities == std::vector<oms::Quantity>({1, 1, 2}),
        "child quantities exactly cover all three fill increments");
  check(fixture.runtime.context().submissions() == 5, "partial fills submit exactly three children");
}

void test_partial_fill_waits_for_active_order_capacity() {
  strat::GridParams params = grid_params();
  params.max_active_orders = 2;
  Fixture fixture(params);
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);
  const std::string sell = only_order(*fixture.grid, 110, oms::Side::Sell);

  emit_trade(fixture, buy, "capped-partial", 1, 1, 1, 90);
  check(fixture.grid->active_order_count() == 2, "partial pairing cannot exceed active-order cap");
  check(fixture.grid->pending_pair_count() == 1, "partial pair waits for order capacity");
  emit_trade(fixture, buy, "capped-partial", 1, 1, 1, 90, true);
  check(fixture.grid->pending_pair_count() == 1, "duplicate partial does not duplicate pending pair");

  emit_trade(fixture, buy, "capped-final", 2, 1, 0, 90);
  check(fixture.grid->orders_at(100, oms::Side::Sell).size() == 1,
        "one freed slot submits the oldest pending pair");
  check(fixture.grid->pending_pair_count() == 1, "remaining pair stays queued at the cap");
  check(fixture.runtime.context().submissions() == 3, "active cap limits child submissions");

  const oms::Result cancel = fixture.runtime.context().cancel(sell);
  check(cancel.ok(), "unrelated active order can be canceled");
  drain_reports(fixture);
  check(fixture.grid->orders_at(100, oms::Side::Sell).size() == 2,
        "cancel terminal report releases capacity for the remaining pair");
  check(fixture.grid->pending_pair_count() == 0, "all fill increments are paired after capacity frees");
}

void test_risk_rejections_do_not_retry() {
  Fixture fixture(grid_params(), 6, 1);

  check(fixture.stats.submissions == 2, "each rejected initial intent is attempted only once");
  check(fixture.stats.risk_rejections == 2, "risk rejections are counted by the context");
  check(fixture.grid->risk_rejections() == 2, "strategy separately records risk rejection count");
  check(fixture.grid->active_order_count() == 0, "synchronous rejection leaves no active mapping");
  check(fixture.runtime.oms().state().orders.empty(), "risk-rejected orders do not enter OMS state");
}

void test_gateway_rejection_does_not_retry() {
  Fixture fixture(grid_params(), 4, 100, false);
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);

  oms::ExecutionReport rejected;
  rejected.report_id = "gateway-rejected";
  rejected.order_id = buy;
  rejected.type = oms::ReportType::Rejected;
  rejected.leaves_quantity = 2;
  rejected.timestamp_ns = 50'000'000;
  fixture.gateway.emit(rejected);
  drain_reports(fixture);

  check(!fixture.grid->has_order(buy), "terminal gateway rejection clears the old mapping");
  check(fixture.grid->gateway_rejections() == 1, "gateway rejection is separately counted");
  const md::MarketEvent event = quote_event(20);
  const strat::MarketView view{&event, nullptr, event.receive_time_ns};
  fixture.grid->on_market(view, fixture.runtime.context());
  check(fixture.runtime.context().submissions() == 2, "later market events do not retry rejection");
}

void test_snapshot_round_trip_preserves_grid_state() {
  strat::GridParams params = grid_params();
  params.max_active_orders = 2;
  Fixture fixture(params);
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);
  emit_trade(fixture, buy, "snapshot-partial", 1, 1, 1, 90);
  const std::vector<std::byte> snapshot = fixture.grid->capture_snapshot();

  strat::GridStrategy restored(grid_params());
  restored.restore_snapshot(snapshot);
  check(restored.capture_snapshot() == snapshot, "grid snapshot round trip is byte-for-byte stable");
  check(restored.active_order_count() == 2 && restored.pending_pair_count() == 1,
        "grid snapshot preserves active orders and pending pair intents");
  check(restored.orders_at(90, oms::Side::Buy).size() == 1 &&
            restored.orders_at(110, oms::Side::Sell).size() == 1,
        "grid snapshot preserves original order mappings");
  check(restored.params().max_active_orders == 2,
        "grid snapshot restores parameters instead of using constructor defaults");

  const auto rejects = [](std::vector<std::byte> data) {
    try {
      strat::GridStrategy candidate(grid_params());
      candidate.restore_snapshot(data);
    } catch (const std::invalid_argument&) {
      return true;
    }
    return false;
  };
  std::vector<std::byte> truncated = snapshot;
  truncated.pop_back();
  check(rejects(std::move(truncated)), "truncated grid snapshot is rejected");
  std::vector<std::byte> trailing = snapshot;
  trailing.push_back(std::byte{0});
  check(rejects(std::move(trailing)), "grid snapshot rejects trailing data");
  std::vector<std::byte> wrong_version = snapshot;
  wrong_version[4] = std::byte{2};
  check(rejects(std::move(wrong_version)), "unsupported grid snapshot version is rejected");
}

void test_cancel_rejected_retains_mapping_until_terminal_cancel() {
  strat::GridParams params = grid_params();
  params.cancel_on_stop = true;
  Fixture fixture(params, 2, 100, true, false);
  const std::string buy = only_order(*fixture.grid, 90, oms::Side::Buy);

  check(fixture.gateway.external_cancel_count() == 2, "cancel-on-stop requests both active orders");
  check(fixture.grid->has_order(buy), "pending cancel retains the grid mapping");
  oms::ExecutionReport rejected;
  rejected.report_id = "cancel-rejected";
  rejected.order_id = buy;
  rejected.type = oms::ReportType::CancelRejected;
  rejected.leaves_quantity = 2;
  rejected.timestamp_ns = 60'000'000;
  fixture.gateway.emit(rejected);
  drain_reports(fixture);

  check(fixture.grid->has_order(buy), "CancelRejected preserves the original order mapping");
  const oms::Order* order = fixture.runtime.context().find_order(buy);
  check(order != nullptr && order->status == oms::OrderStatus::Accepted,
        "CancelRejected returns the OMS order to an active state");
  check(fixture.runtime.context().submissions() == 2, "CancelRejected creates no replacement order");

  check(fixture.runtime.context().cancel(buy).ok(), "order can be canceled after CancelRejected");
  oms::ExecutionReport canceled;
  canceled.report_id = "cancel-final";
  canceled.order_id = buy;
  canceled.type = oms::ReportType::Canceled;
  canceled.leaves_quantity = 0;
  canceled.timestamp_ns = 70'000'000;
  fixture.gateway.emit(canceled);
  drain_reports(fixture);
  check(!fixture.grid->has_order(buy), "terminal Canceled report finally clears the mapping");
}

}  // namespace

int main() {
  test_invalid_parameters();
  test_safe_parameter_updates();
  test_initial_two_sided_orders_and_fixed_levels();
  test_active_exposure_enforces_inventory_caps();
  test_buy_fill_pairs_adjacent_sell();
  test_sell_fill_pairs_adjacent_buy();
  test_partial_and_duplicate_fills_preserve_child_mappings();
  test_partial_fill_waits_for_active_order_capacity();
  test_risk_rejections_do_not_retry();
  test_gateway_rejection_does_not_retry();
  test_snapshot_round_trip_preserves_grid_state();
  test_cancel_rejected_retains_mapping_until_terminal_cancel();
  if (failures != 0) {
    std::fprintf(stderr, "%d grid check(s) failed\n", failures);
    return 1;
  }
  std::printf("strategy grid tests passed\n");
  return 0;
}
