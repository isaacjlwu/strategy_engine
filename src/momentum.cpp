#include "strat/strategies.h"

#include <string>

namespace strat {
namespace {

// EMAs are kept at 1/1024 price precision: plain integer division at price
// magnitudes near 1000 would truncate small moves away and freeze the signal.
constexpr std::int64_t kEmaScale = 1024;

std::int64_t step_ema(std::int64_t current, std::int64_t sample, std::uint32_t period) {
  if (period <= 1) {
    return sample;
  }
  const std::int64_t length = static_cast<std::int64_t>(period);
  return (current * (length - 1) + sample) / length;
}

bool retires(const std::string& order_id, const oms::ExecutionReport& report) {
  if (order_id.empty() || report.order_id != order_id) {
    return false;
  }
  return report.type == oms::ReportType::Canceled || report.type == oms::ReportType::Rejected ||
         (report.type == oms::ReportType::Trade && report.leaves_quantity == 0);
}

}  // namespace

void MomentumStrategy::on_report(const oms::ExecutionReport& report,
                                 StrategyContext& /*context*/) {
  if (retires(active_order_, report)) {
    active_order_.clear();
  }
}

void MomentumStrategy::on_market(const MarketView& view, StrategyContext& context) {
  if (view.event == nullptr || params_.quantity <= 0 || params_.fast_period == 0 ||
      params_.slow_period == 0 || params_.fast_period >= params_.slow_period) {
    return;
  }
  std::int64_t price = view.event->trade_price;
  if (price <= 0) {
    price = view.event->last_price;
  }
  if (price <= 0) {
    price = view.mid();
  }
  if (price <= 0) {
    return;
  }

  const std::int64_t scaled_price = price * kEmaScale;
  if (fast_ema_ == 0) {
    fast_ema_ = scaled_price;
    slow_ema_ = scaled_price;
    previous_fast_ = scaled_price;
    previous_slow_ = scaled_price;
    return;
  }

  previous_fast_ = fast_ema_;
  previous_slow_ = slow_ema_;
  fast_ema_ = step_ema(fast_ema_, scaled_price, params_.fast_period);
  slow_ema_ = step_ema(slow_ema_, scaled_price, params_.slow_period);

  const bool cross_up = previous_fast_ <= previous_slow_ && fast_ema_ > slow_ema_;
  const bool cross_down = previous_fast_ >= previous_slow_ && fast_ema_ < slow_ema_;

  if (!active_order_.empty()) {
    const oms::Order* order = context.find_order(active_order_);
    if (order == nullptr || oms::terminal(order->status)) {
      active_order_.clear();
    } else {
      const bool same_direction = (cross_up && order->command.side == oms::Side::Buy) ||
                                  (cross_down && order->command.side == oms::Side::Sell);
      if (same_direction || (!cross_up && !cross_down)) {
        return;
      }
      // The signal flipped: pull the resting order first. The matching engine
      // still counts it as live, so submitting the reverse here would trip the
      // OMS self-trade guard.
      (void)context.cancel(active_order_);
      active_order_.clear();
      return;
    }
  }
  if (!view.two_sided()) {
    return;
  }

  const oms::Quantity position = context.net_position();

  oms::NewOrderCommand command;
  command.instrument_id = std::string(context.instrument_id());
  command.quantity = params_.quantity;
  command.offset = oms::Offset::Open;

  if (cross_up && position <= 0) {
    command.side = oms::Side::Buy;
    command.price = view.ask();
    command.quantity = params_.quantity - position;
  } else if (cross_down && position >= 0) {
    command.side = oms::Side::Sell;
    command.price = view.bid();
    command.quantity = params_.quantity + position;
  } else {
    return;
  }

  const SubmitOutcome outcome = context.submit(command);
  if (outcome.ok()) {
    active_order_ = outcome.order_id;
  }
}

}  // namespace strat
