#include "oms/gateway.h"
#include "oms/oms.h"
#include "strat/market_feed.h"
#include "strat/runtime.h"
#include "strat/strategies.h"

#include <array>
#include <cstdint>
#include <cstdio>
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

constexpr const char* kInstrument = "IF.SYN";

md::MarketEvent quote_event(std::uint64_t sequence, std::int64_t price) {
  md::MarketEvent event{};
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
  event.depth = 2;
  event.bid_prices[0] = price - 1;
  event.ask_prices[0] = price + 1;
  event.bid_quantities[0] = 10;
  event.ask_quantities[0] = 10;
  event.upper_limit_price = price * 2;
  event.lower_limit_price = 1;
  return event;
}

std::vector<md::MarketEvent> market_events() {
  std::vector<md::MarketEvent> events;
  for (std::uint64_t sequence = 1; sequence <= 5; ++sequence) {
    events.push_back(quote_event(sequence, 1'000 + static_cast<std::int64_t>(sequence)));
  }
  return events;
}

strat::RuntimeConfig runtime_config(oms::Quantity max_order_quantity) {
  strat::RuntimeConfig config;
  config.instrument_id = kInstrument;
  config.strategy_id = "probe";
  config.instrument.id = kInstrument;
  config.instrument.tick_size = 1;
  config.instrument.lot_size = 1;
  config.instrument.reference_price = 1'000;
  config.instrument.lower_limit = 1;
  config.instrument.require_market = true;
  config.risk.max_order_quantity = max_order_quantity;
  config.risk.max_order_notional = 1'000'000'000LL;
  config.risk.allow_short = true;
  config.risk.require_market = true;
  config.risk.allow_replay_market = true;
  config.risk.market_max_age_ns = 0;
  config.account.cash = 1'000'000'000LL;
  return config;
}

class ProbeStrategy final : public strat::Strategy {
 public:
  explicit ProbeStrategy(oms::Quantity quantity) : quantity_(quantity) {}

  void on_market(const strat::MarketView& view, strat::StrategyContext& context) override {
    if (submitted_ || !view.two_sided()) {
      return;
    }
    oms::NewOrderCommand command;
    command.side = oms::Side::Buy;
    command.price = view.bid();
    command.quantity = quantity_;
    command.offset = oms::Offset::Open;
    command.instrument_id = "forged.instrument";
    command.owner_id = "forged-owner";
    command.account_id = "forged-account";
    command.strategy_id = "forged-strategy";
    const strat::SubmitOutcome outcome = context.submit(command);
    submitted_ = true;
    submit_ok_ = outcome.ok();
    submit_code_ = outcome.result.code;
    submit_reason_ = outcome.result.risk;
    order_id_ = outcome.order_id;
  }

  void on_report(const oms::ExecutionReport& report, strat::StrategyContext&) override {
    reports_.push_back(report.type);
    if (report.type == oms::ReportType::Trade) {
      filled_ = report.cumulative_quantity;
    }
  }

  bool submitted() const { return submitted_; }
  bool submit_ok() const { return submit_ok_; }
  oms::ErrorCode submit_code() const { return submit_code_; }
  oms::RiskReason submit_reason() const { return submit_reason_; }
  const std::string& order_id() const { return order_id_; }
  const std::vector<oms::ReportType>& reports() const { return reports_; }
  oms::Quantity filled() const { return filled_; }

 private:
  oms::Quantity quantity_;
  bool submitted_{false};
  bool submit_ok_{false};
  oms::ErrorCode submit_code_{oms::ErrorCode::Ok};
  oms::RiskReason submit_reason_{oms::RiskReason::None};
  std::string order_id_;
  std::vector<oms::ReportType> reports_;
  oms::Quantity filled_{0};
};

void test_market_drives_order() {
  strat::FeedOptions feed_options;
  auto strategy = std::make_unique<ProbeStrategy>(2);
  ProbeStrategy* probe = strategy.get();
  oms::SimulatedGateway gateway(1);

  strat::Runtime runtime(runtime_config(10),
                         std::make_unique<strat::SyntheticFeed>(market_events(), feed_options),
                         gateway, std::move(strategy));
  const strat::RunStats stats = runtime.run();

  check(stats.events == 5, "all market events are consumed");
  check(stats.submissions == 1, "strategy submitted exactly one order");
  check(stats.risk_rejections == 0, "order passed risk");
  check(stats.market_rejections == 0, "market snapshots were accepted");
  check(probe->submitted() && probe->submit_ok(), "submit returned ok");
  check(!runtime.oms().state().kill_switch.global, "no kill switch was triggered");
  check(runtime.oms().state().markets.contains(kInstrument), "market snapshot reached the OMS");

  const oms::Order* order = runtime.oms().find_order(probe->order_id());
  check(order != nullptr, "order exists in the OMS");
  if (order != nullptr) {
    check(order->status == oms::OrderStatus::Accepted, "order reached Accepted");
    check(order->command.quantity == 2, "order quantity is preserved");
    check(order->command.instrument_id == kInstrument, "runtime overrides forged instrument");
    check(order->command.owner_id == "strategy-owner", "runtime overrides forged owner");
    check(order->command.account_id == "strategy-account", "runtime overrides forged account");
    check(order->command.strategy_id == "probe", "runtime overrides forged strategy");
    check(order->command.order_id == "run-1:probe:o1", "run-scoped order id is deterministic");
  }
  check(!probe->reports().empty(), "strategy received the gateway report");
  bool accepted_seen = false;
  for (const oms::ReportType type : probe->reports()) {
    accepted_seen = accepted_seen || type == oms::ReportType::Accepted;
  }
  check(accepted_seen, "Accepted report reached the strategy");
}

void test_risk_rejection_reaches_strategy() {
  strat::FeedOptions feed_options;
  auto strategy = std::make_unique<ProbeStrategy>(5);
  ProbeStrategy* probe = strategy.get();
  oms::SimulatedGateway gateway(2);

  strat::Runtime runtime(runtime_config(1),
                         std::make_unique<strat::SyntheticFeed>(market_events(), feed_options),
                         gateway, std::move(strategy));
  const strat::RunStats stats = runtime.run();

  check(!probe->submit_ok(), "oversized order is rejected");
  check(probe->submit_code() == oms::ErrorCode::RiskRejected, "rejection is a risk rejection");
  check(probe->submit_reason() == oms::RiskReason::QuantityLimit, "rejection reason is quantity");
  check(stats.risk_rejections == 1, "risk rejection is counted");
  check(runtime.oms().state().orders.empty(), "no order is stored after rejection");
}

void test_fill_updates_position() {
  strat::FeedOptions feed_options;
  auto strategy = std::make_unique<ProbeStrategy>(2);
  ProbeStrategy* probe = strategy.get();
  oms::SimulatedGateway gateway(3);

  strat::Runtime runtime(runtime_config(10),
                         std::make_unique<strat::SyntheticFeed>(market_events(), feed_options),
                         gateway, std::move(strategy));
  const strat::RunStats stats = runtime.run();
  check(stats.submissions == 1, "order submitted before the fill");

  oms::ExecutionReport trade;
  trade.report_id = "probe-trade-1";
  trade.order_id = probe->order_id();
  trade.type = oms::ReportType::Trade;
  trade.last_price = 1'000;  // at the resting bid, inside the limit price
  trade.last_quantity = 2;
  trade.cumulative_quantity = 2;
  trade.leaves_quantity = 0;
  trade.timestamp_ns = 50'000'000;
  gateway.emit(trade);

  check(runtime.pump_reports() == 1, "fill report is delivered to the strategy");
  check(probe->filled() == 2, "strategy observed the cumulative fill");
  check(runtime.oms().state().trades.size() == 1, "OMS recorded one trade");

  const auto& positions = runtime.oms().state().account.positions;
  const auto found = positions.find(kInstrument);
  check(found != positions.end(), "position bucket exists");
  if (found != positions.end()) {
    check(found->second.long_quantity() == 2, "long position reflects the fill");
  }
  check(runtime.context().net_position() == 2, "context exposes the net position");
}

void test_gateway_failure_is_reported() {
  strat::FeedOptions feed_options;
  auto strategy = std::make_unique<ProbeStrategy>(1);
  ProbeStrategy* probe = strategy.get();
  oms::SimulatedGateway gateway(4);

  strat::Runtime runtime(runtime_config(10),
                         std::make_unique<strat::SyntheticFeed>(market_events(), feed_options),
                         gateway, std::move(strategy));
  gateway.disconnect();
  const strat::RunStats stats = runtime.run();

  check(!probe->submit_ok(), "order fails without a gateway session");
  check(probe->submit_code() == oms::ErrorCode::GatewayUnavailable, "failure is a gateway failure");
  check(stats.gateway_failures == 1, "gateway failure is counted");
}

class LifecycleStrategy final : public strat::Strategy {
 public:
  void on_init(strat::StrategyContext&) override { ++calls_[0]; }
  void on_start(strat::StrategyContext&) override { ++calls_[1]; }
  void on_market(const strat::MarketView&, strat::StrategyContext&) override { ++calls_[2]; }
  void on_bar(const md::preprocess::Bar&, strat::StrategyContext&) override { ++calls_[3]; }
  void on_stop(strat::StrategyContext&) override { ++calls_[4]; }
  void on_destroy(strat::StrategyContext&) override { ++calls_[5]; }
  oms::Result set_parameter(std::string_view name, std::int64_t value) override {
    if (name != "quantity" || value <= 0) {
      return {oms::ErrorCode::RiskRejected, oms::RiskReason::InvalidField, false, "invalid"};
    }
    parameter_ = value;
    return {};
  }

  std::array<int, 6> calls_{};
  std::int64_t parameter_{0};
};

void test_filter_sequence_lifecycle_and_parameters() {
  auto events = market_events();
  md::MarketEvent other = quote_event(2, 1'100);
  other.instrument_id = 99;
  events.insert(events.begin() + 1, other);
  events.insert(events.begin() + 2, quote_event(1, 999));
  auto strategy = std::make_unique<LifecycleStrategy>();
  LifecycleStrategy* lifecycle = strategy.get();
  oms::SimulatedGateway gateway(5);
  strat::Runtime runtime(runtime_config(10),
                         std::make_unique<strat::SyntheticFeed>(std::move(events)), gateway,
                         std::move(strategy));
  check(runtime.set_parameter("quantity", 3).ok(), "runtime parameter update succeeds");
  check(!runtime.set_parameter("quantity", 0).ok(), "invalid runtime parameter is rejected");
  const strat::RunStats stats = runtime.run();
  check(stats.events == 5, "only ordered target events reach the runtime");
  check(stats.filtered_events == 1, "foreign instrument is filtered");
  check(stats.stale_events == 1, "stale target event is not dispatched");
  check(lifecycle->parameter_ == 3, "strategy received the runtime parameter");
  check(lifecycle->calls_ == std::array<int, 6>{1, 1, 5, 0, 1, 1},
        "init/start/market/stop/destroy lifecycle is balanced");
  check(stats.orders_sent == 0, "read-only lifecycle strategy sends no orders");
}

void test_trade_bars_and_callback_failure() {
  std::vector<md::MarketEvent> events;
  for (std::uint64_t sequence = 1; sequence <= 3; ++sequence) {
    auto event = quote_event(sequence, 1'000 + static_cast<std::int64_t>(sequence));
    event.kind = md::EventKind::Trade;
    event.trade_price = event.last_price;
    event.trade_quantity = 2;
    event.amount_scale = 1;
    events.push_back(event);
  }
  auto strategy = std::make_unique<LifecycleStrategy>();
  LifecycleStrategy* lifecycle = strategy.get();
  oms::SimulatedGateway gateway(6);
  auto config = runtime_config(10);
  config.bar_period_ns = 1'000'000;
  strat::Runtime runtime(config, std::make_unique<strat::SyntheticFeed>(std::move(events)),
                         gateway, std::move(strategy));
  const strat::RunStats stats = runtime.run();
  check(stats.error.empty(), "valid trade aggregation has no runtime error");
  check(stats.bars == 3, "two period closes and the final flush produce three bars");
  check(lifecycle->calls_[3] == 3, "closed bars reach on_bar");

  class ThrowingStrategy final : public strat::Strategy {
   public:
    void on_start(strat::StrategyContext&) override { started = true; }
    void on_market(const strat::MarketView&, strat::StrategyContext&) override {
      throw std::runtime_error("intentional");
    }
    void on_stop(strat::StrategyContext&) override { stopped = true; }
    void on_destroy(strat::StrategyContext&) override { destroyed = true; }
    bool started{false};
    bool stopped{false};
    bool destroyed{false};
  };
  auto throwing = std::make_unique<ThrowingStrategy>();
  ThrowingStrategy* throwing_probe = throwing.get();
  oms::SimulatedGateway failing_gateway(7);
  strat::Runtime failing(runtime_config(10),
                         std::make_unique<strat::SyntheticFeed>(market_events()), failing_gateway,
                         std::move(throwing));
  const strat::RunStats failed = failing.run();
  check(failed.strategy_errors == 1 && !failed.error.empty(), "strategy exception fails the run");
  check(throwing_probe->started && throwing_probe->stopped && throwing_probe->destroyed,
        "strategy exception still runs cleanup callbacks");
}

void test_latency_metrics() {
  strat::LatencyRecorder recorder(2);
  recorder.record(1);
  recorder.record(2);
  recorder.record(3);
  const strat::LatencyStats latency = recorder.snapshot();
  check(latency.count == 2 && latency.dropped == 1 && latency.total_ns == 3,
        "recorder retains capacity and reports dropped observations");
  check(latency.p50 == 1 && latency.p99 == 2 && latency.p999 == 2 && latency.max == 2,
        "recorder computes nearest-rank percentiles");

  auto config = runtime_config(10);
  config.collect_latency = true;
  config.latency_capacity = 8;
  auto strategy = std::make_unique<ProbeStrategy>(1);
  oms::SimulatedGateway gateway(8);
  strat::Runtime runtime(config, std::make_unique<strat::SyntheticFeed>(market_events()), gateway,
                         std::move(strategy));
  const strat::RunStats stats = runtime.run();
  check(stats.error.empty(), "instrumented runtime completes without errors");
  check(stats.tick_to_order.count == 1 && stats.tick_to_order.dropped == 0,
        "accepted order produces one tick-to-order sample");
  check(stats.on_market.count == 5, "every valid market callback is measured");
  check(stats.on_report.count == stats.reports, "every delivered report callback is measured");
  check(stats.order_to_report.count == 1 && stats.order_to_trade.count == 0,
        "accepted-only order measures report latency without inventing a trade");
  check(stats.tick_to_order.max > 0 && stats.order_to_report.max > 0,
        "recorded latencies use positive steady-clock durations");
}

}  // namespace

int main() {
  test_market_drives_order();
  test_risk_rejection_reaches_strategy();
  test_fill_updates_position();
  test_gateway_failure_is_reported();
  test_filter_sequence_lifecycle_and_parameters();
  test_trade_bars_and_callback_failure();
  test_latency_metrics();
  if (failures != 0) {
    std::fprintf(stderr, "%d runtime check(s) failed\n", failures);
    return 1;
  }
  std::printf("strategy engine runtime tests passed\n");
  return 0;
}
